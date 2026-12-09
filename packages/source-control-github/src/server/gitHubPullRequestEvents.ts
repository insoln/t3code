import type { ProviderChangeRequestEventKind } from "@t3tools/source-control-core/server/PullRequestProvider";
import { normalizeHost } from "@t3tools/source-control-core/server/pullRequestUtils";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Random from "effect/Random";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as Sse from "effect/encoding/Sse";
import { HttpClient, HttpClientRequest } from "effect/http";

import * as GitHubRest from "./GitHubRest.ts";

const EVENT_KIND_BY_TYPE: Readonly<Record<string, ProviderChangeRequestEventKind>> = {
  "com.github.pull_request.review.submitted.v1": "remarks",
  "com.github.pull_request.head.changed.v1": "head",
  "com.github.pull_request.state.changed.v1": "state",
  "com.github.pull_request.merge_conflict.v1": "conflict",
  "com.github.pull_request.check_suite.status.changed.v1": "checks",
};
const EVENT_TYPES = Object.keys(EVENT_KIND_BY_TYPE);
const API_ORIGIN = "https://api.github.com";
/** GitHub sends a keep-alive at least every 15 seconds while a stream is idle. */
const SILENCE_LIMIT = Duration.seconds(45);
/** A connection open this long was healthy, however it ended. */
const HEALTHY_AFTER = Duration.minutes(2);
/** GitHub enables event streams per account, so a refusal holds for a while. */
const REFUSED_PAUSE = Duration.hours(1);
/** Another watch ending may free a slot under the per-account subscription limit. */
const LIMIT_PAUSE = Duration.minutes(10);
const MAX_FAILURES = 6;
const MAX_BACKOFF_MS = 60_000;
/** Consecutive 404s on distinct PRs before concluding the host/account lacks event streams. */
const UNSUPPORTED_NOT_FOUND_THRESHOLD = 3;
const UNSUPPORTED_HOST_STATUSES = new Set([403, 405, 410, 501]);

const Subscription = Schema.Struct({
  id: Schema.Union([Schema.String, Schema.Number]),
  events_url: Schema.String,
});
const decodeSubscription = Schema.decodeUnknownOption(Schema.fromJsonString(Subscription));

const decodeStreamEnd = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ outcome: Schema.String })),
);

/**
 * How a connection ended. `renew` means the subscription expired or lost access, and `personal`
 * that the app's token was refused where the user's own may still read.
 */
type EndingKind = "reconnect" | "renew" | "personal" | "stop";
interface Ending {
  readonly _tag: "ending";
  readonly kind: EndingKind;
}

const ending = (kind: EndingKind): Ending => ({ _tag: "ending", kind });

const endingOf = (data: string): Ending =>
  Option.match(decodeStreamEnd(data), {
    onNone: () => ending("reconnect"),
    onSome: ({ outcome }) => ending(outcome === "subscription_ended" ? "renew" : "reconnect"),
  });

export interface PullRequestEventsInput {
  readonly host: string;
  readonly repository: string;
  readonly number: number;
}

/**
 * Emits `"opened"` when a connection opens, so a reader catches up on what it missed, then a
 * targeted category per change GitHub reports, and `"disconnected"` if an active connection drops
 * into reconnect backoff. Ends quietly when GitHub refuses the subscription; the caller polls.
 */
export const make = Effect.gen(function* () {
  const rest = yield* GitHubRest.GitHubRest;
  const httpClient = yield* HttpClient.HttpClient;
  /** Keyed by host for account-wide refusals, and by pull request for one it cannot read. */
  const refusedUntil = new Map<string, number>();
  /** Keyed by host for 422 subscription-slot exhaustion; cleared early when a watch unsubscribes. */
  const limitUntil = new Map<string, number>();
  /** Hosts where at least one subscription succeeded, distinguishing per-PR 404s from unsupported accounts. */
  const supportedHosts = new Set<string>();
  const consecutiveNotFound = new Map<string, number>();
  // Serialize subscription POSTs so caller priority order is respected and one 403/422 stops the burst.
  const subscribeGate = Semaphore.makeUnsafe(1);

  const resourceUrlOf = (input: PullRequestEventsInput) =>
    `https://${input.host}/${input.repository}/pull/${input.number}`;

  const pauseRefused = (key: string, now: number) =>
    Effect.sync(() => refusedUntil.set(key, now + Duration.toMillis(REFUSED_PAUSE)));

  const pauseLimit = (host: string, now: number) =>
    Effect.sync(() => limitUntil.set(host, now + Duration.toMillis(LIMIT_PAUSE)));

  const subscribe = Effect.fn("GitHubPullRequestEvents.subscribe")(function* (
    input: PullRequestEventsInput,
  ) {
    return yield* subscribeGate.withPermit(
      Effect.gen(function* () {
        const resourceUrl = resourceUrlOf(input);
        const now = yield* Clock.currentTimeMillis;
        if (
          Math.max(
            refusedUntil.get(input.host) ?? 0,
            refusedUntil.get(resourceUrl) ?? 0,
            limitUntil.get(input.host) ?? 0,
          ) > now
        ) {
          return Option.none();
        }
        const response = yield* rest
          .rest({
            host: input.host,
            operation: "subscribePullRequestEvents",
            method: "POST",
            path: "event-subscriptions",
            body: { resource_url: resourceUrl, event_types: EVENT_TYPES },
          })
          .pipe(
            Effect.asSome,
            Effect.catchTags({
              GitHubApiNotFoundError: () =>
                Effect.sync(() => {
                  refusedUntil.set(resourceUrl, now + Duration.toMillis(REFUSED_PAUSE));
                  if (!supportedHosts.has(input.host)) {
                    const count = (consecutiveNotFound.get(input.host) ?? 0) + 1;
                    consecutiveNotFound.set(input.host, count);
                    if (count >= UNSUPPORTED_NOT_FOUND_THRESHOLD) {
                      consecutiveNotFound.delete(input.host);
                      refusedUntil.set(input.host, now + Duration.toMillis(REFUSED_PAUSE));
                    }
                  }
                  return Option.none();
                }),
              GitHubApiResponseError: (error) =>
                (UNSUPPORTED_HOST_STATUSES.has(error.status)
                  ? pauseRefused(input.host, now)
                  : error.status === 422
                    ? pauseLimit(input.host, now)
                    : Effect.void
                ).pipe(Effect.as(Option.none())),
            }),
            Effect.catch((error) =>
              Effect.logDebug("pull request event subscription failed", { error }).pipe(
                Effect.as(Option.none()),
              ),
            ),
          );
        if (Option.isNone(response)) return Option.none();
        // The stream request carries the token, so its URL must stay on GitHub's API.
        return decodeSubscription(response.value.body).pipe(
          Option.filter(({ events_url }) => URL.parse(events_url)?.origin === API_ORIGIN),
          Option.tap(() => {
            supportedHosts.add(input.host);
            consecutiveNotFound.delete(input.host);
            return Option.some(undefined);
          }),
        );
      }),
    );
  });

  const unsubscribe = Effect.fn("GitHubPullRequestEvents.unsubscribe")(function* (
    host: string,
    id: string | number,
  ) {
    yield* rest
      .rest({
        host,
        operation: "unsubscribePullRequestEvents",
        method: "DELETE",
        path: `event-subscriptions/${encodeURIComponent(String(id))}`,
      })
      .pipe(
        // Deleting a subscription frees a slot immediately under the per-account 422 limit.
        Effect.tap(() => Effect.sync(() => limitUntil.delete(host))),
        Effect.ignore,
      );
  });

  /** One SSE connection: `"opened"`, typed change categories, and last, how it ended. */
  const connection = (
    input: PullRequestEventsInput,
    eventsUrl: string,
    personal: boolean,
  ): Stream.Stream<ProviderChangeRequestEventKind | Ending> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const held = yield* rest.credential(input.host, { personal });
        const response = yield* (
          httpClient
            .execute(
              HttpClientRequest.get(eventsUrl).pipe(
                HttpClientRequest.setHeaders({
                  accept: "text/event-stream",
                  "x-github-api-version": "2022-11-28",
                  "user-agent": "t3code",
                  authorization: `Bearer ${Redacted.value(held.token)}`,
                }),
              ),
            )
            // Client spans would carry the subscription URL.
            .pipe(Effect.provideService(HttpClient.TracerDisabledWhen, () => true))
        );
        if (response.status === 403 || response.status === 404) {
          if (held.source === "app") return Stream.succeed(ending("personal"));
          const now = yield* Clock.currentTimeMillis;
          yield* pauseRefused(response.status === 403 ? input.host : resourceUrlOf(input), now);
          return Stream.succeed(ending("stop"));
        }
        if (response.status !== 200) return Stream.succeed(ending("reconnect"));
        return response.stream.pipe(
          Stream.timeoutOrElse({ duration: SILENCE_LIMIT, orElse: () => Stream.fail("silent") }),
          Stream.decodeText,
          Stream.pipeThroughChannel(Sse.decode()),
          Stream.map((frame): ProviderChangeRequestEventKind | Ending =>
            frame.event === "github.stream.end"
              ? endingOf(frame.data)
              : (EVENT_KIND_BY_TYPE[frame.event] ?? "unknown"),
          ),
          Stream.prepend<ProviderChangeRequestEventKind | Ending>(["opened"]),
          // A close without GitHub's end frame is reconnected like one with it.
          Stream.concat(Stream.succeed(ending("reconnect"))),
          Stream.takeUntil((element) => typeof element !== "string"),
        );
      }),
    ).pipe(
      Stream.catchCause((cause) =>
        Stream.fromEffect(
          Effect.logDebug("pull request event stream failed", { cause }).pipe(
            Effect.as(ending("reconnect")),
          ),
        ),
      ),
    );

  const backoff = Effect.fn("GitHubPullRequestEvents.backoff")(function* (failures: number) {
    const jitter = yield* Random.next;
    yield* Effect.sleep(
      Duration.millis(Math.min(MAX_BACKOFF_MS, 1_000 * 2 ** failures) * (0.5 + jitter / 2)),
    );
  });

  return (input: PullRequestEventsInput): Stream.Stream<ProviderChangeRequestEventKind> => {
    const target = { ...input, host: normalizeHost(input.host) };
    if (target.host !== "github.com") return Stream.empty;

    /** Follows one subscription; sets `session.renew` when it needs replacing. */
    const follow = (
      session: { renew: boolean },
      eventsUrl: string,
      personal: boolean,
      failuresSoFar: number,
    ): Stream.Stream<ProviderChangeRequestEventKind> =>
      Stream.unwrap(
        Clock.currentTimeMillis.pipe(
          Effect.map((openedAt) => {
            let reason: EndingKind = "reconnect";
            let opened = false;
            let changes = 0;
            return connection(target, eventsUrl, personal).pipe(
              Stream.flatMap((element) => {
                if (typeof element === "string") {
                  if (element === "opened") opened = true;
                  changes += 1;
                  return Stream.succeed(element);
                }
                reason = element.kind;
                return Stream.empty;
              }),
              Stream.concat(
                Stream.unwrap(
                  Clock.currentTimeMillis.pipe(
                    Effect.map((closedAt) => {
                      // The first change is the opening; an event or a long life proves it worked.
                      const healthy =
                        changes > 1 || closedAt - openedAt >= Duration.toMillis(HEALTHY_AFTER);
                      const failures = healthy ? 0 : failuresSoFar + 1;
                      const disconnect = opened
                        ? Stream.succeed<ProviderChangeRequestEventKind>("disconnected")
                        : Stream.empty;
                      switch (reason) {
                        case "stop":
                          return Stream.empty;
                        case "renew":
                          session.renew = true;
                          return disconnect;
                        case "personal":
                          return personal
                            ? Stream.empty
                            : follow(session, eventsUrl, true, failuresSoFar);
                        case "reconnect":
                          return failures > MAX_FAILURES
                            ? Stream.empty
                            : disconnect.pipe(
                                Stream.concat(Stream.fromEffectDrain(backoff(failures))),
                                Stream.concat(follow(session, eventsUrl, personal, failures)),
                              );
                      }
                    }),
                  ),
                ),
              ),
            );
          }),
        ),
      );

    /** One subscription, deleted once its stream has closed. */
    const subscription = (session: {
      renew: boolean;
    }): Stream.Stream<ProviderChangeRequestEventKind> =>
      Stream.unwrap(
        Effect.acquireRelease(subscribe(target), (held) =>
          Option.isSome(held) ? unsubscribe(target.host, held.value.id) : Effect.void,
        ).pipe(
          Effect.map(
            Option.match({
              onNone: () => Stream.empty,
              onSome: ({ events_url }) => follow(session, events_url, false, 0),
            }),
          ),
        ),
      );

    const subscribed = (): Stream.Stream<ProviderChangeRequestEventKind> =>
      Stream.suspend(() => {
        const session = { renew: false };
        return subscription(session).pipe(
          Stream.concat(
            Stream.suspend(() =>
              session.renew
                ? Stream.fromEffectDrain(backoff(0)).pipe(Stream.concat(subscribed()))
                : Stream.empty,
            ),
          ),
        );
      });

    return subscribed();
  };
});
