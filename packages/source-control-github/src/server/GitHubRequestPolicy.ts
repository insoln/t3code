import { normalizeHost } from "@t3tools/source-control-core/server/pullRequestUtils";
import { SourceControlProviderKind } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";

import * as Option from "effect/Option";
import * as Result from "effect/Result";

import * as GitHubAppSignIn from "./GitHubAppSignIn.ts";
import * as GitHubCredentials from "./GitHubCredentials.ts";
import * as GitHubQuota from "./GitHubQuota.ts";

const DEFAULT_TIMEOUT = Duration.seconds(30);
/**
 * GitHub's secondary limits penalize concurrent bursts; throttle background reads after a
 * secondary limit or below 25% remaining quota, stepping back up every 4 consecutive successes.
 */
const CONCURRENCY = 8;
const SECONDARY_THROTTLED_CONCURRENCY = 2;
const LOW_QUOTA_CONCURRENCY = 3;
const LOW_QUOTA_RATIO = 0.25;
const RECOVERY_SUCCESS_STEP = 4;
const SECONDARY_PACING_INTERVAL_MS = 250;
const LOW_QUOTA_PACING_INTERVAL_MS = 200;
const REQUEST_HEADERS = { "x-github-api-version": "2022-11-28", "user-agent": "t3code" };

/** Pin requests to this host's credential across account switches. Keep it out of RPCs/cache keys. */
export const PinnedGitHubCredential = Context.Reference<{
  readonly host: string;
  readonly token: Redacted.Redacted<string>;
  readonly credentialFingerprint: string;
  readonly source?: GitHubCredentials.GitHubCredentialSource;
  readonly account?: string;
} | null>("@t3tools/source-control-github/server/GitHubRequestPolicy/PinnedGitHubCredential", {
  defaultValue: () => null,
});

export class GitHubApiRequestError extends Schema.TaggedError<GitHubApiRequestError>()(
  "GitHubApiRequestError",
  { host: Schema.String, operation: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `Could not reach GitHub at ${this.host}.`;
  }
}

export class GitHubApiAuthenticationError extends Schema.TaggedError<GitHubApiAuthenticationError>()(
  "GitHubApiAuthenticationError",
  { host: Schema.String, operation: Schema.String },
) {
  override get message(): string {
    return `GitHub refused the credential for ${this.host}. Run \`gh auth login --hostname ${this.host}\` and retry.`;
  }
}

export class GitHubApiRateLimitError extends Schema.TaggedError<GitHubApiRateLimitError>()(
  "GitHubApiRateLimitError",
  {
    host: Schema.String,
    operation: Schema.String,
    resource: Schema.optionalKey(Schema.String),
    retryAt: Schema.optionalKey(Schema.Finite),
  },
) {
  override get message(): string {
    return "GitHub API rate limit exceeded.";
  }
}

export class GitHubApiNotFoundError extends Schema.TaggedError<GitHubApiNotFoundError>()(
  "GitHubApiNotFoundError",
  {
    host: Schema.String,
    operation: Schema.String,
    githubErrors: Schema.optionalKey(Schema.Array(Schema.String)),
    /** The source of the credential the refused request carried, when known. */
    credential: Schema.optionalKey(GitHubCredentials.GitHubCredentialSource),
    /** The login that credential belongs to, when known. */
    account: Schema.optionalKey(Schema.String),
    /** GitHub read the repository and missed something in it, so the credential is not why. */
    repositoryVisible: Schema.optionalKey(Schema.Boolean),
  },
) {
  /** Which credential was refused and where to change it; none when it read the repository. */
  get accessHint(): string | undefined {
    return this.repositoryVisible === true
      ? undefined
      : GitHubCredentials.credentialAccessHint({
          host: this.host,
          source: this.credential,
          account: this.account,
        });
  }

  /** What is missing, for a caller that knows the credential can read the repository. */
  get withinRepository(): string {
    return `GitHub could not find the requested resource.${this.said}`;
  }

  private get said(): string {
    return this.githubErrors !== undefined && this.githubErrors.length > 0
      ? ` GitHub said: ${this.githubErrors.join("; ")}`
      : "";
  }

  override get message(): string {
    const hint = this.accessHint;
    return hint === undefined
      ? this.withinRepository
      : `GitHub could not find the requested resource, or the credential cannot see it.${this.said} ${hint} ${GitHubCredentials.ACCESS_HINT_STAKES}`;
  }
}

export class GitHubApiResponseError extends Schema.TaggedError<GitHubApiResponseError>()(
  "GitHubApiResponseError",
  {
    host: Schema.String,
    operation: Schema.String,
    status: Schema.Int,
    githubErrors: Schema.optionalKey(Schema.Array(Schema.String)),
    githubErrorTypes: Schema.optionalKey(Schema.Array(Schema.NullOr(Schema.String))),
  },
) {
  override get message(): string {
    return this.githubErrors !== undefined && this.githubErrors.length > 0
      ? `GitHub returned an error: ${this.githubErrors.join("; ")}`
      : `GitHub returned HTTP ${this.status}.`;
  }
}

/** GraphQL reports a refusal as typed errors on an HTTP 200. */
export const isForbiddenResponse = (error: GitHubApiResponseError): boolean =>
  error.status === 403 ||
  (error.githubErrorTypes?.includes("FORBIDDEN") === true &&
    error.githubErrorTypes.every((type) => type === "FORBIDDEN" || type === "NOT_FOUND"));

export type GitHubApiError =
  | GitHubCredentials.GitHubCredentialUnavailableError
  | GitHubAppSignIn.GitHubAppSessionError
  | GitHubApiRequestError
  | GitHubApiAuthenticationError
  | GitHubApiRateLimitError
  | GitHubApiNotFoundError
  | GitHubApiResponseError
  | SourceControlRateLimit.SourceControlRateLimitPausedError;

export function gitHubApiUrls(host: string): { readonly rest: string; readonly graphql: string } {
  const normalized = normalizeHost(host);
  if (normalized === "github.com") {
    return { rest: "https://api.github.com", graphql: "https://api.github.com/graphql" };
  }
  if (normalized.endsWith(".ghe.com")) {
    return {
      rest: `https://api.${normalized}`,
      graphql: `https://api.${normalized}/graphql`,
    };
  }
  return { rest: `https://${normalized}/api/v3`, graphql: `https://${normalized}/api/graphql` };
}

function rateLimitAttributes(
  headers: Readonly<Record<string, string | undefined>>,
): Record<string, number | string> {
  const attributes: Record<string, number | string> = {};
  for (const [header, name] of [
    ["x-ratelimit-limit", "github.ratelimit.limit"],
    ["x-ratelimit-remaining", "github.ratelimit.remaining"],
    ["x-ratelimit-used", "github.ratelimit.used"],
    ["x-ratelimit-reset", "github.ratelimit.reset"],
  ] as const) {
    const value = GitHubQuota.parseHeaderNumber(headers[header]);
    if (value !== undefined) attributes[name] = value;
  }
  const resource = headers["x-ratelimit-resource"];
  if (resource !== undefined) attributes["github.ratelimit.resource"] = resource;
  return attributes;
}

function isPrimaryQuotaExhausted(headers: Readonly<Record<string, string | undefined>>): boolean {
  const remaining = GitHubQuota.parseHeaderNumber(headers["x-ratelimit-remaining"]);
  return remaining !== undefined && remaining <= 0;
}

function retryAtFrom(
  headers: Readonly<Record<string, string | undefined>>,
  now: number,
  primaryExhausted: boolean,
): number | undefined {
  const fromRetryAfter = SourceControlRateLimit.retryAtFromHeader(headers["retry-after"], now);
  if (fromRetryAfter !== undefined) return fromRetryAfter;
  // x-ratelimit-reset is the hourly primary-window reset; secondary limits must not freeze for an hour.
  if (!primaryExhausted) return undefined;
  const reset = GitHubQuota.parseHeaderNumber(headers["x-ratelimit-reset"]);
  if (reset === undefined) return undefined;
  const resetAtMs = reset * 1_000;
  return Number.isFinite(resetAtMs) && resetAtMs > now ? resetAtMs : undefined;
}

/**
 * HTTP 200 GraphQL rate limits use RATE_LIMITED or untyped errors with quota headers. A 403 is a
 * limit only when its quota, body, Retry-After or GraphQL errors name one (older hosts say
 * "abuse detection mechanism"): a proxy in front of GitHub Enterprise can refuse with
 * `Retry-After` alone.
 */
export function isRateLimited(input: {
  readonly status: number;
  readonly headers: Readonly<Record<string, string | undefined>>;
  readonly graphqlErrors?: ReadonlyArray<{ readonly type?: unknown; readonly message?: unknown }>;
  readonly body?: string;
}): boolean {
  const { status, headers, graphqlErrors: errors } = input;
  const primaryExhausted = isPrimaryQuotaExhausted(headers);
  const hasRetryAfter =
    headers["retry-after"] !== undefined && headers["retry-after"].trim().length > 0;
  return (
    status === 429 ||
    (errors !== undefined &&
      (primaryExhausted ||
        errors.some(
          (error) =>
            error.type === "RATE_LIMITED" ||
            (typeof error.message === "string" &&
              /exceeded a secondary rate limit|rate limit (already )?exceeded|abuse detection mechanism/i.test(
                error.message,
              )),
        ))) ||
    (status === 403 &&
      (primaryExhausted ||
        hasRetryAfter ||
        namesLimit(input.body) ||
        (errors ?? []).some((error) => namesLimit(error.message))))
  );
}

function namesLimit(text: unknown): boolean {
  return typeof text === "string" && /rate limit|abuse detection mechanism/i.test(text);
}

export type GitHubAnswer<A> = {
  readonly status: number | undefined;
  readonly headers: Readonly<Record<string, string | undefined>>;
} & (
  | {
      readonly _tag: "Ok";
      readonly value: A;
      /** GitHub left part of the answer out as not found or forbidden for this credential. */
      readonly withheld?: boolean;
    }
  | { readonly _tag: "RateLimited" | "Unauthorized" | "NotFound" }
  | { readonly _tag: "Failed"; readonly messages?: ReadonlyArray<string> | undefined }
);

export interface GitHubRequest {
  readonly host: string;
  readonly operation: string;
  /** The quota the request spends: `core` for REST, `graphql` for GraphQL. */
  readonly resource: string;
  readonly allowReserve: boolean;
  /** Covers sending and reading the answer. Defaults to 30 seconds. */
  readonly timeout?: Duration.Input | undefined;
}

/** REST/GraphQL share credentials and slots, with per-resource quota reserves, pauses, and pacing. */
export class GitHubRequestPolicy extends Context.Service<
  GitHubRequestPolicy,
  {
    /**
     * send receives auth/version headers and where the credential they carry came from; its
     * failures pass through unchanged.
     */
    readonly request: <A, E, R>(
      input: GitHubRequest,
      send: (
        headers: Readonly<Record<string, string>>,
        held: GitHubCredentialOrigin,
      ) => Effect.Effect<GitHubAnswer<A>, E, R>,
    ) => Effect.Effect<A, E | GitHubApiError, R>;
    /**
     * The credential requests to `host` use: a token saved in Settings, else the app sign-in,
     * else `GH_TOKEN` or `gh`. `personal` skips the app, for repositories it cannot reach.
     */
    readonly credential: (
      host: string,
      options?: { readonly personal?: boolean },
    ) => Effect.Effect<GitHubHeldCredential, GitHubApiError>;
    /** The app sign-in's own credential, whatever else outranks it; none when not signed in. */
    readonly appCredential: (
      host: string,
    ) => Effect.Effect<Option.Option<GitHubHeldCredential>, GitHubAppSignIn.GitHubAppSessionError>;
  }
>()("@t3tools/source-control-github/server/GitHubRequestPolicy") {}

/** Where a credential came from and whose it is: safe to put in an error, unlike the token. */
export interface GitHubCredentialOrigin {
  readonly source?: GitHubCredentials.GitHubCredentialSource;
  readonly account?: string;
}

const originOf = (held: GitHubCredentialOrigin): GitHubCredentialOrigin => ({
  ...(held.source === undefined ? {} : { source: held.source }),
  ...(held.account === undefined ? {} : { account: held.account }),
});

export interface GitHubHeldCredential {
  readonly source?: GitHubCredentials.GitHubCredentialSource;
  readonly account?: string;
  readonly token: Redacted.Redacted<string>;
  readonly fingerprint: string;
}

interface ChosenCredential extends GitHubHeldCredential {
  readonly fromApp: boolean;
}

/**
 * The app reaches only repositories where it is installed. A not-found or "not accessible by
 * integration" answer to its token is worth one more try with the user's own credential.
 */
function refusedToApp<A>(answer: GitHubAnswer<A>): boolean {
  switch (answer._tag) {
    case "NotFound":
      return true;
    case "Ok":
      return answer.withheld === true;
    case "Failed":
      return (
        answer.status === 403 &&
        (answer.messages ?? []).some((message) => /not accessible by integration/i.test(message))
      );
    default:
      return false;
  }
}

interface PacingBucket {
  maxConcurrency: number;
  consecutiveSuccesses: number;
  generation: number;
  nextStartAtMs: number;
  inFlight: number;
  readonly waiters: Array<Deferred.Deferred<void>>;
}

/** @public */
export const make = Effect.gen(function* () {
  const credentials = yield* GitHubCredentials.GitHubCredentials;
  const appSignIn = yield* GitHubAppSignIn.GitHubAppSignIn;
  const quota = yield* GitHubQuota.GitHubQuota;
  const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
  const slots = yield* Semaphore.make(CONCURRENCY);
  const pacingBuckets = new Map<string, PacingBucket>();

  const getOrCreateBucket = (key: string): PacingBucket => {
    let bucket = pacingBuckets.get(key);
    if (bucket === undefined) {
      bucket = {
        maxConcurrency: CONCURRENCY,
        consecutiveSuccesses: 0,
        generation: 0,
        nextStartAtMs: 0,
        inFlight: 0,
        waiters: [],
      };
      pacingBuckets.set(key, bucket);
    }
    return bucket;
  };

  // Uninterruptible so a shifted waiter is always completed (prevents lost-wakeup deadlock).
  const wakeNext = (bucket: PacingBucket) =>
    Effect.uninterruptible(
      Effect.suspend(() => {
        const next = bucket.waiters.shift();
        return next === undefined ? Effect.void : Deferred.succeed(next, undefined);
      }),
    );

  const isBucketIdle = (bucket: PacingBucket, now: number) =>
    bucket.inFlight === 0 &&
    bucket.waiters.length === 0 &&
    bucket.maxConcurrency >= CONCURRENCY &&
    bucket.nextStartAtMs <= now;

  const pruneIfIdle = (key: string, bucket: PacingBucket, now: number) => {
    if (pacingBuckets.get(key) === bucket && isBucketIdle(bucket, now)) {
      pacingBuckets.delete(key);
    }
    if (pacingBuckets.size > 64) {
      for (const [candidateKey, candidate] of pacingBuckets) {
        if (isBucketIdle(candidate, now)) pacingBuckets.delete(candidateKey);
      }
    }
  };

  const isQuotaLow = (host: string, resource: string) =>
    quota
      .remainingRatio(host, resource)
      .pipe(Effect.map((ratio) => ratio !== undefined && ratio < LOW_QUOTA_RATIO));

  const recordSecondaryThrottle = (key: string) =>
    Effect.sync(() => {
      const bucket = getOrCreateBucket(key);
      bucket.maxConcurrency = Math.min(bucket.maxConcurrency, SECONDARY_THROTTLED_CONCURRENCY);
      bucket.consecutiveSuccesses = 0;
      bucket.generation += 1;
      bucket.nextStartAtMs = 0;
    });

  // Background pacing helpers share the enclosing REST/GraphQL transport span.
  const recordPacingSuccess = Effect.fnUntraced(function* (
    key: string,
    expectedGeneration: number,
  ) {
    const bucket = pacingBuckets.get(key);
    if (
      bucket === undefined ||
      bucket.maxConcurrency >= CONCURRENCY ||
      bucket.generation !== expectedGeneration
    ) {
      return;
    }
    bucket.consecutiveSuccesses += 1;
    if (bucket.consecutiveSuccesses < RECOVERY_SUCCESS_STEP) return;
    bucket.consecutiveSuccesses = 0;
    bucket.maxConcurrency = Math.min(CONCURRENCY, bucket.maxConcurrency + 1);
    if (bucket.waiters.length > 0) {
      yield* wakeNext(bucket);
    } else if (bucket.maxConcurrency >= CONCURRENCY) {
      pruneIfIdle(key, bucket, yield* Clock.currentTimeMillis);
    }
  });

  const withBackgroundPacing = Effect.fnUntraced(function* <A, E, R>(
    key: string,
    host: string,
    resource: string,
    admitAndCheck: Effect.Effect<number, SourceControlRateLimit.SourceControlRateLimitPausedError>,
    run: Effect.Effect<A, E, R>,
  ) {
    let quotaLow = yield* isQuotaLow(host, resource);
    const existing = pacingBuckets.get(key);
    if (!quotaLow) {
      if (existing === undefined) return yield* run;
      if (
        existing.maxConcurrency >= CONCURRENCY &&
        existing.inFlight === 0 &&
        existing.waiters.length === 0
      ) {
        pacingBuckets.delete(key);
        return yield* run;
      }
    }
    yield* admitAndCheck;
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        let waited = false;
        let acquiredBucket: PacingBucket | undefined;
        while (acquiredBucket === undefined) {
          const bucket = getOrCreateBucket(key);
          const limit = Math.min(
            bucket.maxConcurrency,
            quotaLow ? LOW_QUOTA_CONCURRENCY : CONCURRENCY,
          );
          if (bucket.inFlight < limit) {
            bucket.inFlight += 1;
            if (bucket.inFlight < limit && bucket.waiters.length > 0) {
              yield* wakeNext(bucket);
            }
            acquiredBucket = bucket;
            break;
          }
          waited = true;
          const waiter = yield* Deferred.make<void>();
          bucket.waiters.push(waiter);
          yield* restore(Deferred.await(waiter)).pipe(
            Effect.onInterrupt(() =>
              Effect.gen(function* () {
                const index = bucket.waiters.indexOf(waiter);
                if (index !== -1) {
                  bucket.waiters.splice(index, 1);
                } else {
                  yield* wakeNext(bucket);
                }
                pruneIfIdle(key, bucket, yield* Clock.currentTimeMillis);
              }),
            ),
          );
          quotaLow = yield* isQuotaLow(host, resource);
        }
        const bucket = acquiredBucket;
        return yield* restore(
          Effect.gen(function* () {
            if (waited) yield* admitAndCheck;
            const intervalMs =
              bucket.maxConcurrency < CONCURRENCY
                ? SECONDARY_PACING_INTERVAL_MS
                : quotaLow
                  ? LOW_QUOTA_PACING_INTERVAL_MS
                  : 0;
            if (intervalMs > 0) {
              const now = yield* Clock.currentTimeMillis;
              const previousNext = bucket.nextStartAtMs;
              const startAt = previousNext > now ? previousNext : now;
              const reservedNext = startAt + intervalMs;
              bucket.nextStartAtMs = reservedNext;
              const waitMs = startAt - now;
              if (waitMs > 0) {
                yield* Effect.sleep(Duration.millis(waitMs)).pipe(
                  Effect.onInterrupt(() =>
                    Effect.sync(() => {
                      if (bucket.nextStartAtMs === reservedNext) {
                        bucket.nextStartAtMs = previousNext;
                      }
                    }),
                  ),
                );
              }
            }
            return yield* run;
          }),
        ).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              bucket.inFlight = Math.max(0, bucket.inFlight - 1);
              yield* wakeNext(bucket);
              pruneIfIdle(key, bucket, yield* Clock.currentTimeMillis);
            }),
          ),
        );
      }),
    );
  });

  const personalCredential = (host: string) =>
    credentials.get(host).pipe(
      Effect.map((held): ChosenCredential => ({
        token: held.token,
        fingerprint: held.fingerprint,
        ...originOf(held),
        fromApp: false,
      })),
    );

  const appCredential: GitHubRequestPolicy["Service"]["appCredential"] = Effect.fn(
    "GitHubRest.appCredential",
  )(function* (host) {
    const token = yield* appSignIn.token(normalizeHost(host));
    if (Option.isNone(token)) return Option.none();
    return Option.some({
      source: "app" as const,
      token: Redacted.make(token.value),
      fingerprint: yield* credentials.fingerprint(normalizeHost(host), token.value),
    });
  });

  const choose = Effect.fn("GitHubRest.credential")(function* (host: string, personal: boolean) {
    const pinned = yield* PinnedGitHubCredential;
    if (pinned !== null) {
      if (pinned.host !== host) {
        return yield* new GitHubApiAuthenticationError({ host, operation: "credential" });
      }
      return {
        token: pinned.token,
        fingerprint: pinned.credentialFingerprint,
        ...originOf(pinned),
        fromApp: false,
      } satisfies ChosenCredential;
    }
    const saved = yield* credentials.saved(host);
    if (Option.isSome(saved)) {
      return {
        token: saved.value.token,
        fingerprint: saved.value.fingerprint,
        source: saved.value.source,
        fromApp: false,
      };
    }
    if (personal) return yield* personalCredential(host);
    const app = yield* Effect.result(appCredential(host));
    // An app session that cannot refresh right now steps aside for the user's own credential.
    if (Result.isFailure(app)) {
      return yield* personalCredential(host).pipe(Effect.mapError(() => app.failure));
    }
    if (Option.isNone(app.success)) return yield* personalCredential(host);
    return { ...app.success.value, fromApp: true } satisfies ChosenCredential;
  });

  const credential: GitHubRequestPolicy["Service"]["credential"] = (host, options) =>
    choose(normalizeHost(host), options?.personal === true).pipe(
      Effect.map((held) => ({
        token: held.token,
        fingerprint: held.fingerprint,
        ...originOf(held),
      })),
    );

  // The REST/GraphQL transport span owns request and quota metadata.
  const request: GitHubRequestPolicy["Service"]["request"] = Effect.fnUntraced(function* <A, E, R>(
    input: GitHubRequest,
    send: (
      headers: Readonly<Record<string, string>>,
      held: GitHubCredentialOrigin,
    ) => Effect.Effect<GitHubAnswer<A>, E, R>,
  ) {
    const host = normalizeHost(input.host);
    const resource = SourceControlRateLimit.normalizeResource(input.resource) ?? "core";
    const context = { host, operation: input.operation };
    yield* Effect.annotateCurrentSpan({
      "github.host": host,
      "github.operation": input.operation,
      "github.resource": resource,
    });
    const scope = yield* SourceControlRateLimit.CredentialScope;
    // Isolate pauses per resource (`graphql` vs `core` vs `search`) so one quota never freezes another.
    const key = { provider: SourceControlProviderKind.make("github"), host, resource };

    const recordSuccess = Effect.fnUntraced(function* (
      lease: number,
      bucketKey: string,
      pacingGeneration: number,
    ) {
      yield* limits.recordSuccess({ ...key, lease });
      yield* recordPacingSuccess(bucketKey, pacingGeneration);
    });

    // Settlement annotates the request span with status and rate-limit attributes.
    const settle = Effect.fnUntraced(function* (
      lease: number,
      answer: GitHubAnswer<A>,
      held: ChosenCredential,
      bucketKey: string,
      pacingGeneration: number,
    ) {
      yield* quota.observe(host, answer.headers, resource);
      yield* Effect.annotateCurrentSpan({
        ...(answer.status === undefined ? {} : { "http.response.status_code": answer.status }),
        ...rateLimitAttributes(answer.headers),
      });
      switch (answer._tag) {
        case "Ok":
          yield* recordSuccess(lease, bucketKey, pacingGeneration);
          return answer.value;
        case "RateLimited": {
          const headerResource = SourceControlRateLimit.normalizeResource(
            answer.headers["x-ratelimit-resource"],
          );
          const sameResourceHeaders = headerResource === undefined || headerResource === resource;
          const primaryExhausted = sameResourceHeaders && isPrimaryQuotaExhausted(answer.headers);
          const retryAt = retryAtFrom(
            answer.headers,
            yield* Clock.currentTimeMillis,
            primaryExhausted,
          );
          yield* limits.recordRateLimit({ ...key, lease, retryAt });
          if (!primaryExhausted) {
            yield* recordSecondaryThrottle(bucketKey);
          }
          yield* Effect.annotateCurrentSpan({
            "github.rate_limited": true,
            "github.rate_limit.kind": primaryExhausted ? "primary" : "secondary",
            ...(retryAt === undefined ? {} : { "github.retry_at": retryAt }),
          });
          return yield* new GitHubApiRateLimitError({
            ...context,
            resource,
            ...(retryAt === undefined ? {} : { retryAt }),
          });
        }
        case "Unauthorized":
          // The source may hold a newer token than the one that was refused.
          yield* appSignIn.invalidate(host, Redacted.value(held.token));
          yield* credentials.invalidate(host);
          return yield* new GitHubApiAuthenticationError(context);
        case "NotFound":
          return yield* new GitHubApiNotFoundError({
            ...context,
            ...(held.source === undefined ? {} : { credential: held.source }),
            ...(held.account === undefined ? {} : { account: held.account }),
          });
        case "Failed":
          return yield* new GitHubApiResponseError({
            ...context,
            status: answer.status ?? 200,
            ...(answer.messages === undefined ? {} : { githubErrors: answer.messages }),
          });
      }
    });

    /** One send under `held`; `Retry` hands an app-refused request to the user's credential. */
    const attempt = Effect.fnUntraced(function* (held: ChosenCredential) {
      const effectiveScope = scope || held.fingerprint;
      const bucketKey = `${host}\0${resource}\0${effectiveScope}`;
      const admitAndCheck = quota.admit(host, resource, { allowReserve: input.allowReserve }).pipe(
        Effect.andThen(limits.check(key, input.allowReserve ? { allowPaused: true } : undefined)),
        Effect.tapError((paused) =>
          Effect.annotateCurrentSpan({
            "github.paused": true,
            "github.retry_at": paused.retryAt,
          }),
        ),
      );

      const executeAttempt = slots.withPermit(
        Effect.gen(function* () {
          const lease = yield* admitAndCheck;
          const pacingGeneration = pacingBuckets.get(bucketKey)?.generation ?? 0;
          // One deadline covers the headers and the body: a host that answers headers and then
          // stalls must not hold a shared slot for undici's own five-minute body timeout.
          const answer = yield* send(
            { ...REQUEST_HEADERS, authorization: `Bearer ${Redacted.value(held.token)}` },
            originOf(held),
          ).pipe(
            Effect.timeoutOrElse({
              duration: input.timeout ?? DEFAULT_TIMEOUT,
              orElse: () =>
                Effect.fail(
                  new GitHubApiRequestError({ ...context, cause: new Cause.TimeoutError() }),
                ),
            }),
          );
          if (held.fromApp && refusedToApp(answer)) {
            const personal = yield* Effect.option(personalCredential(host));
            if (Option.isSome(personal)) {
              yield* quota.observe(host, answer.headers, resource);
              yield* recordSuccess(lease, bucketKey, pacingGeneration);
              yield* Effect.annotateCurrentSpan({ "github.app_refused": true });
              return { _tag: "Retry", with: personal.value } as const;
            }
          }
          return {
            _tag: "Done",
            value: yield* settle(lease, answer, held, bucketKey, pacingGeneration),
          } as const;
        }),
      );

      const guarded = input.allowReserve
        ? executeAttempt
        : withBackgroundPacing(bucketKey, host, resource, admitAndCheck, executeAttempt);

      // The rate-limit scope follows the credential, so a pause on one account never blocks another.
      return yield* guarded.pipe(
        Effect.provideService(SourceControlRateLimit.CredentialScope, effectiveScope),
      );
    });

    // Only an app credential is handed on, so this runs at most twice.
    let held = yield* choose(host, false);
    while (true) {
      const outcome = yield* attempt(held);
      if (outcome._tag === "Done") return outcome.value;
      held = outcome.with;
    }
  });

  return GitHubRequestPolicy.of({ request, credential, appCredential });
});

export const layer = Layer.effect(GitHubRequestPolicy, make);
