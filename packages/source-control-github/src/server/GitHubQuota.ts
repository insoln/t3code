import { SourceControlProviderKind } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";

const RESERVE_RATIO = 0.1;

interface QuotaSnapshot {
  readonly limit: number;
  readonly remaining: number;
  readonly resetAtMs: number;
}

export function parseHeaderNumber(value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  const trimmed = value.trim();
  if (trimmed.length === 0) return undefined;
  const parsed = Number(trimmed);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function quotaFromHeaders(
  headers: Readonly<Record<string, string | undefined>>,
  fallbackResource?: string,
): (QuotaSnapshot & { readonly resource: string }) | null {
  const resource =
    SourceControlRateLimit.normalizeResource(headers["x-ratelimit-resource"]) ??
    SourceControlRateLimit.normalizeResource(fallbackResource);
  const limit = parseHeaderNumber(headers["x-ratelimit-limit"]);
  const remaining = parseHeaderNumber(headers["x-ratelimit-remaining"]);
  const reset = parseHeaderNumber(headers["x-ratelimit-reset"]);
  if (
    resource === undefined ||
    limit === undefined ||
    limit <= 0 ||
    remaining === undefined ||
    remaining < 0 ||
    reset === undefined
  ) {
    return null;
  }
  return { resource, limit, remaining, resetAtMs: reset * 1_000 };
}

/** Local debits would drift: 304s and requests that never reach GitHub spend nothing. */
export class GitHubQuota extends Context.Service<
  GitHubQuota,
  {
    readonly admit: (
      host: string,
      resource: string,
      options?: { readonly allowReserve: boolean },
    ) => Effect.Effect<void, SourceControlRateLimit.SourceControlRateLimitPausedError>;
    readonly remainingRatio: (host: string, resource: string) => Effect.Effect<number | undefined>;
    readonly observe: (
      host: string,
      headers: Readonly<Record<string, string | undefined>>,
      fallbackResource?: string,
    ) => Effect.Effect<void>;
  }
>()("@t3tools/source-control-github/server/GitHubQuota") {}

const make = Effect.sync(() => {
  const snapshots = new Map<string, QuotaSnapshot>();
  const keyOf = (host: string, resource: string, scope: string) =>
    `${host.trim().toLowerCase()}\0${resource}\0${scope}`;

  // Shares the enclosing quota or transport span.
  const activeSnapshot = Effect.fnUntraced(function* (host: string, resource: string) {
    const now = yield* Clock.currentTimeMillis;
    const normalizedResource = SourceControlRateLimit.normalizeResource(resource) ?? "";
    const key = keyOf(host, normalizedResource, yield* SourceControlRateLimit.CredentialScope);
    const snapshot = snapshots.get(key);
    if (snapshot === undefined || snapshot.resetAtMs <= now) {
      if (snapshot !== undefined) snapshots.delete(key);
      return { normalizedResource, snapshot: undefined };
    }
    return { normalizedResource, snapshot };
  });

  const admit: GitHubQuota["Service"]["admit"] = Effect.fn("GitHubQuota.admit")(
    function* (host, resource, options) {
      const { normalizedResource, snapshot } = yield* activeSnapshot(host, resource);
      if (snapshot === undefined) return;
      const floor = options?.allowReserve === true ? 1 : snapshot.limit * RESERVE_RATIO;
      if (snapshot.remaining >= floor) return;
      return yield* new SourceControlRateLimit.SourceControlRateLimitPausedError({
        provider: SourceControlProviderKind.make("github"),
        host: host.trim().toLowerCase(),
        ...(normalizedResource.length > 0 ? { resource: normalizedResource } : {}),
        retryAt: snapshot.resetAtMs,
      });
    },
  );

  // Shares the enclosing REST/GraphQL transport span.
  const remainingRatio: GitHubQuota["Service"]["remainingRatio"] = Effect.fnUntraced(
    function* (host, resource) {
      const { snapshot } = yield* activeSnapshot(host, resource);
      return snapshot === undefined ? undefined : snapshot.remaining / snapshot.limit;
    },
  );

  const observe: GitHubQuota["Service"]["observe"] = Effect.fn("GitHubQuota.observe")(
    function* (host, headers, fallbackResource) {
      const quota = quotaFromHeaders(headers, fallbackResource);
      if (quota === null) return;
      const key = keyOf(host, quota.resource, yield* SourceControlRateLimit.CredentialScope);
      const previous = snapshots.get(key);
      // Regional responses can increase the balance within a window.
      if (previous !== undefined && quota.resetAtMs < previous.resetAtMs) return;
      if (
        previous !== undefined &&
        previous.resetAtMs === quota.resetAtMs &&
        previous.remaining === quota.remaining &&
        previous.limit === quota.limit
      ) {
        return;
      }
      snapshots.set(key, {
        limit: quota.limit,
        remaining: quota.remaining,
        resetAtMs: quota.resetAtMs,
      });
    },
  );

  return GitHubQuota.of({ admit, remainingRatio, observe });
});

export const layer = Layer.effect(GitHubQuota, make);
