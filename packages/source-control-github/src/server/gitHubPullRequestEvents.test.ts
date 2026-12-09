import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as GitHubPullRequestEvents from "./gitHubPullRequestEvents.ts";
import { GitHubApiNotFoundError, GitHubApiResponseError } from "./GitHubRequestPolicy.ts";
import * as GitHubRest from "./GitHubRest.ts";

const target = { host: "github.com", repository: "pingdotgg/t3code", number: 15 };

const sse = (...frames: ReadonlyArray<readonly [string, string]>) =>
  frames.map(([event, data]) => `event: ${event}\ndata: ${data}\n\n`).join("");

function fakeRest(
  subscribe: (
    count: number,
  ) => Effect.Effect<string, GitHubApiResponseError | GitHubApiNotFoundError>,
  signedIn = true,
) {
  const posts: Array<unknown> = [];
  const deletes: Array<string> = [];
  const rest = GitHubRest.GitHubRest.of({
    rest: (input) =>
      input.method === "DELETE"
        ? Effect.sync(() => {
            deletes.push(input.path);
            return { status: 204, headers: {}, body: "", truncated: false, invalidUtf8: false };
          })
        : Effect.suspend(() => {
            posts.push(input.body);
            return subscribe(posts.length);
          }).pipe(
            Effect.map((body) => ({
              status: 201,
              headers: {},
              body,
              truncated: false,
              invalidUtf8: false,
            })),
          ),
    credential: (_host, options) =>
      Effect.succeed(
        !signedIn || options?.personal === true
          ? { token: Redacted.make("user-token"), fingerprint: "user", source: "gh" as const }
          : { token: Redacted.make("app-token"), fingerprint: "app", source: "app" as const },
      ),
    appCredential: () =>
      Effect.succeed(
        signedIn
          ? Option.some({
              token: Redacted.make("app-token"),
              fingerprint: "app",
              source: "app" as const,
            })
          : Option.none(),
      ),
  });
  return { rest, posts, deletes };
}

const eventsOf = (rest: GitHubRest.GitHubRest["Service"], httpClient: HttpClient.HttpClient) =>
  GitHubPullRequestEvents.make.pipe(
    Effect.provideService(GitHubRest.GitHubRest, rest),
    Effect.provideService(HttpClient.HttpClient, httpClient),
  );

const subscription = (id: number) =>
  Effect.succeed(
    JSON.stringify({ id, events_url: `https://api.github.com/event-subscriptions/${id}/events` }),
  );

it.effect("follows a pull request across a refused app token, reconnects, and renewals", () =>
  Effect.gen(function* () {
    const { rest, posts, deletes } = fakeRest(subscription);
    const connections: Array<string> = [];
    const answers = [
      // The app is not installed on this repository; the user's own token reads it.
      () => new Response(null, { status: 404 }),
      () =>
        new Response(
          sse(
            ["com.github.pull_request.head.changed.v1", "{}"],
            ["com.github.pull_request.check_suite.status.changed.v1", "{}"],
            ["com.github.pull_request.review.submitted.v1", "{}"],
            ["github.stream.end", '{"outcome":"reconnect","reason":"shutdown"}'],
          ),
        ),
      () =>
        new Response(
          sse(["github.stream.end", '{"outcome":"subscription_ended","reason":"expired"}']),
        ),
      () => new Response(": heartbeat\n\n"),
    ];
    const httpClient = HttpClient.make((request) =>
      Effect.sync(() => {
        connections.push(`${request.url} ${request.headers.authorization}`);
        return HttpClientResponse.fromWeb(request, answers[connections.length - 1]!());
      }),
    );

    const events = yield* eventsOf(rest, httpClient);
    const fiber = yield* events(target).pipe(Stream.take(8), Stream.runCollect, Effect.forkChild);
    yield* TestClock.adjust("5 minutes");
    assert.deepEqual(yield* Fiber.join(fiber), [
      "opened",
      "head",
      "checks",
      "remarks",
      "disconnected",
      "opened",
      "disconnected",
      "opened",
    ]);

    assert.deepEqual(connections, [
      "https://api.github.com/event-subscriptions/1/events Bearer app-token",
      "https://api.github.com/event-subscriptions/1/events Bearer user-token",
      "https://api.github.com/event-subscriptions/1/events Bearer user-token",
      "https://api.github.com/event-subscriptions/2/events Bearer app-token",
    ]);
    assert.deepEqual(posts[0], {
      resource_url: "https://github.com/pingdotgg/t3code/pull/15",
      event_types: [
        "com.github.pull_request.review.submitted.v1",
        "com.github.pull_request.head.changed.v1",
        "com.github.pull_request.state.changed.v1",
        "com.github.pull_request.merge_conflict.v1",
        "com.github.pull_request.check_suite.status.changed.v1",
      ],
    });
    assert.deepEqual(deletes, ["event-subscriptions/1", "event-subscriptions/2"]);
  }),
);

it.effect("gives up on a silent stream and deletes its subscription", () =>
  Effect.gen(function* () {
    const { rest, posts, deletes } = fakeRest(subscription);
    let connections = 0;
    // Answers, then never sends a byte, not even a keep-alive.
    const httpClient = HttpClient.make((request) =>
      Effect.sync(() => {
        connections += 1;
        return HttpClientResponse.fromWeb(request, new Response(new ReadableStream()));
      }),
    );
    const events = yield* eventsOf(rest, httpClient);
    const fiber = yield* events(target).pipe(Stream.runCollect, Effect.forkChild);
    yield* TestClock.adjust("15 minutes");

    const emitted = yield* Fiber.join(fiber);
    assert.equal(
      emitted.filter((kind) => kind === "opened").length,
      7,
      "one catch-up read per connection",
    );
    assert.equal(emitted.filter((kind) => kind === "disconnected").length, 6);
    assert.equal(connections, 7);
    assert.equal(posts.length, 1);
    assert.deepEqual(deletes, ["event-subscriptions/1"]);
  }),
);

it.effect(
  "subscribes with non-app credentials and falls back cleanly on refusals and 422 limits",
  () =>
    Effect.gen(function* () {
      const personal = fakeRest(subscription, false);
      const personalConnections: Array<string> = [];
      const personalClient = HttpClient.make((request) =>
        Effect.sync(() => {
          personalConnections.push(`${request.url} ${request.headers.authorization}`);
          return HttpClientResponse.fromWeb(
            request,
            new Response(sse(["com.github.pull_request.check_suite.status.changed.v1", "{}"])),
          );
        }),
      );
      const personalEvents = yield* eventsOf(personal.rest, personalClient);
      assert.deepEqual(yield* personalEvents(target).pipe(Stream.take(2), Stream.runCollect), [
        "opened",
        "checks",
      ]);
      assert.deepEqual(personalConnections, [
        "https://api.github.com/event-subscriptions/1/events Bearer user-token",
      ]);
      assert.deepEqual(personal.deletes, ["event-subscriptions/1"]);

      // Non-app credential refused at SSE connection deletes subscription and pauses the host.
      const personalRefused = fakeRest(subscription, false);
      const personalRefusedClient = HttpClient.make((request) =>
        Effect.sync(() => HttpClientResponse.fromWeb(request, new Response(null, { status: 403 }))),
      );
      const personalRefusedEvents = yield* eventsOf(personalRefused.rest, personalRefusedClient);
      assert.equal(yield* Stream.runCount(personalRefusedEvents(target)), 0);
      assert.equal(yield* Stream.runCount(personalRefusedEvents({ ...target, number: 16 })), 0);
      assert.equal(personalRefused.posts.length, 1);
      assert.deepEqual(personalRefused.deletes, ["event-subscriptions/1"]);

      const httpClient = HttpClient.make(() => Effect.die("no stream without a subscription"));
      const signedIn = fakeRest(subscription);
      const enterprise = { ...target, host: "ghe.example.com" };
      assert.equal(
        yield* Stream.runCount((yield* eventsOf(signedIn.rest, httpClient))(enterprise)),
        0,
      );
      assert.equal(signedIn.posts.length, 0);

      const refused = fakeRest(() =>
        Effect.fail(
          new GitHubApiResponseError({
            host: "github.com",
            operation: "subscribePullRequestEvents",
            status: 403,
          }),
        ),
      );
      const events = yield* eventsOf(refused.rest, httpClient);
      assert.equal(yield* Stream.runCount(events(target)), 0);
      assert.equal(yield* Stream.runCount(events({ ...target, number: 16 })), 0);
      assert.equal(refused.posts.length, 1, "a refused account is not asked again for an hour");
      yield* TestClock.adjust("61 minutes");
      assert.equal(yield* Stream.runCount(events(target)), 0);
      assert.equal(refused.posts.length, 2);

      const missing = fakeRest(() =>
        Effect.fail(
          new GitHubApiNotFoundError({
            host: "github.com",
            operation: "subscribePullRequestEvents",
          }),
        ),
      );
      const missingEvents = yield* eventsOf(missing.rest, httpClient);
      assert.equal(yield* Stream.runCount(missingEvents(target)), 0);
      assert.equal(yield* Stream.runCount(missingEvents(target)), 0);
      assert.equal(missing.posts.length, 1, "a pull request it cannot see is not asked again");
      assert.equal(yield* Stream.runCount(missingEvents({ ...target, number: 16 })), 0);
      assert.equal(missing.posts.length, 2, "other pull requests on the host still subscribe");
      // Repeated 404s with no prior success indicate the account lacks event streams; pause the host.
      assert.equal(yield* Stream.runCount(missingEvents({ ...target, number: 17 })), 0);
      assert.equal(yield* Stream.runCount(missingEvents({ ...target, number: 18 })), 0);
      assert.equal(missing.posts.length, 3, "third consecutive 404 pauses the host for an hour");

      const unsupported = fakeRest(() =>
        Effect.fail(
          new GitHubApiResponseError({
            host: "github.com",
            operation: "subscribePullRequestEvents",
            status: 501,
          }),
        ),
      );
      const unsupportedEvents = yield* eventsOf(unsupported.rest, httpClient);
      assert.equal(yield* Stream.runCount(unsupportedEvents(target)), 0);
      assert.equal(yield* Stream.runCount(unsupportedEvents({ ...target, number: 16 })), 0);
      assert.equal(unsupported.posts.length, 1, "unsupported status pauses the host immediately");

      // Hitting the 422 subscription limit pauses the host until a subscription is deleted.
      let activeSubscriptions = 0;
      const limited = fakeRest((count) =>
        activeSubscriptions >= 1
          ? Effect.fail(
              new GitHubApiResponseError({
                host: "github.com",
                operation: "subscribePullRequestEvents",
                status: 422,
              }),
            )
          : Effect.sync(() => {
              activeSubscriptions += 1;
              return JSON.stringify({
                id: count,
                events_url: `https://api.github.com/event-subscriptions/${count}/events`,
              });
            }),
      );
      const limitedRest = GitHubRest.GitHubRest.of({
        ...limited.rest,
        rest: (input) =>
          limited.rest.rest(input).pipe(
            Effect.tap(() =>
              input.method === "DELETE"
                ? Effect.sync(() => {
                    activeSubscriptions = Math.max(0, activeSubscriptions - 1);
                  })
                : Effect.void,
            ),
          ),
      });
      const firstOpened = yield* Deferred.make<void>();
      const openClient = HttpClient.make((request) =>
        Deferred.succeed(firstOpened, undefined).pipe(
          Effect.as(HttpClientResponse.fromWeb(request, new Response(new ReadableStream()))),
        ),
      );
      const limitedEvents = yield* eventsOf(limitedRest, openClient);
      const first = yield* limitedEvents(target).pipe(Stream.runDrain, Effect.forkChild);
      yield* Deferred.await(firstOpened);
      assert.equal(yield* Stream.runCount(limitedEvents({ ...target, number: 16 })), 0);
      assert.equal(yield* Stream.runCount(limitedEvents({ ...target, number: 17 })), 0);
      assert.equal(limited.posts.length, 2, "422 pauses subsequent POSTs");

      // Closing the first subscription frees a slot and lifts the 422 pause immediately.
      yield* Fiber.interrupt(first);
      assert.deepEqual(limited.deletes, ["event-subscriptions/1"]);
      assert.deepEqual(
        yield* limitedEvents({ ...target, number: 16 }).pipe(Stream.take(1), Stream.runCollect),
        ["opened"],
      );
      assert.equal(limited.posts.length, 3);
    }),
);
