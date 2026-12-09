import { SourceControlProviderKind } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import * as SourceControlRateLimit from "./SourceControlRateLimit.ts";

const github = { provider: SourceControlProviderKind.make("github"), host: "github.com" };

it("parses Retry-After seconds and HTTP dates", () => {
  assert.equal(SourceControlRateLimit.retryAtFromHeader("120", 1_000), 121_000);
  assert.equal(
    SourceControlRateLimit.retryAtFromHeader("Thu, 01 Jan 1970 00:02:01 GMT", 1_000),
    121_000,
  );
  assert.isUndefined(SourceControlRateLimit.retryAtFromHeader("0", 1_000));
  assert.isUndefined(SourceControlRateLimit.retryAtFromHeader("later", 1_000));
});

it.effect("lets an interactive request through without clearing an active pause", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(1_000);
    const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
    const lease = yield* limits.check(github);
    yield* limits.recordRateLimit({ ...github, lease, retryAt: 121_000 });

    const interactiveLease = yield* limits.check(github, { allowPaused: true });
    yield* limits.recordSuccess({ ...github, lease: interactiveLease });

    assert.equal(interactiveLease, 1);
    assert.equal((yield* Effect.flip(limits.check(github))).retryAt, 121_000);

    yield* limits.recordRateLimit({ ...github, lease: interactiveLease, retryAt: 61_000 });
    assert.equal((yield* Effect.flip(limits.check(github))).retryAt, 121_000);
  }).pipe(Effect.provide(SourceControlRateLimit.layer)),
);

it.effect("does not let an older success clear a concurrent pause", () =>
  Effect.gen(function* () {
    const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
    const firstLease = yield* limits.check(github);
    const concurrentLease = yield* limits.check(github);

    yield* limits.recordRateLimit({ ...github, lease: firstLease });
    yield* limits.recordSuccess({ ...github, lease: concurrentLease });

    assert.equal((yield* Effect.flip(limits.check(github))).retryAt, 30_000);
  }).pipe(Effect.provide(SourceControlRateLimit.layer)),
);

it.effect("isolates pauses by resource while keeping resource-less keys independent", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(1_000);
    const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
    const graphql = { ...github, resource: "graphql" };
    const core = { ...github, resource: "core" };
    const search = { ...github, resource: "search" };

    const lease = yield* limits.check(graphql);
    yield* limits.recordRateLimit({ ...graphql, lease, retryAt: 121_000 });

    const paused = yield* Effect.flip(limits.check(graphql));
    assert.equal(paused.resource, "graphql");
    assert.equal(paused.retryAt, 121_000);
    assert.include(paused.detail, "graphql");

    assert.equal(yield* limits.check(core), 0);
    assert.equal(yield* limits.check(search), 0);
    assert.equal(yield* limits.check(github), 0);
  }).pipe(Effect.provide(SourceControlRateLimit.layer)),
);

it.effect("backs off fallback cooldowns exponentially and resets after a post-pause success", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(0);
    const limits = yield* SourceControlRateLimit.SourceControlRateLimit;
    const graphql = { ...github, resource: "graphql" };

    const l1 = yield* limits.check(graphql);
    yield* limits.recordRateLimit({ ...graphql, lease: l1 });
    assert.equal((yield* Effect.flip(limits.check(graphql))).retryAt, 30_000);

    yield* TestClock.setTime(30_000);
    const l2 = yield* limits.check(graphql);
    yield* limits.recordRateLimit({ ...graphql, lease: l2 });
    assert.equal((yield* Effect.flip(limits.check(graphql))).retryAt, 90_000);

    yield* TestClock.setTime(90_000);
    const l3 = yield* limits.check(graphql);
    yield* limits.recordRateLimit({ ...graphql, lease: l3 });
    assert.equal((yield* Effect.flip(limits.check(graphql))).retryAt, 210_000);

    yield* TestClock.setTime(210_000);
    const l4 = yield* limits.check(graphql);
    yield* limits.recordSuccess({ ...graphql, lease: l4 });

    const l5 = yield* limits.check(graphql);
    yield* limits.recordRateLimit({ ...graphql, lease: l5 });
    assert.equal((yield* Effect.flip(limits.check(graphql))).retryAt, 240_000);
  }).pipe(Effect.provide(SourceControlRateLimit.layer)),
);
