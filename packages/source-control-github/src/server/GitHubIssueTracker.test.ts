import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse, type HttpClientRequest } from "effect/http";
import { IssueTemplateList } from "@t3tools/contracts";
import * as GitHubAppAccess from "./GitHubAppAccess.ts";
import * as GitHubAppSignIn from "./GitHubAppSignIn.ts";
import * as GitHubCredentials from "./GitHubCredentials.ts";
import * as GitHubRest from "./GitHubRest.ts";
import * as GitHubQuota from "./GitHubQuota.ts";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";
import * as GitHubIssueTracker from "./GitHubIssueTracker.ts";

const runBatched = <A, E, R>(effect: Effect.Effect<A, E, R>, flushes = 1) =>
  Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(effect);
    for (let i = 0; i < flushes; i++) {
      yield* TestClock.adjust("10 millis");
    }
    return yield* Fiber.join(fiber);
  });

const aliasData = (data: Record<string, unknown>, index = 0) =>
  Object.fromEntries(Object.entries(data).map(([key, value]) => [`_${index}_${key}`, value]));

const jsonResponse = (request: HttpClientRequest.HttpClientRequest, body: unknown) =>
  Effect.succeed(
    HttpClientResponse.fromWeb(
      request,
      new Response(JSON.stringify(body), { headers: { "content-type": "application/json" } }),
    ),
  );

const DETAIL_RESPONSE = JSON.stringify({
  data: {
    viewer: { login: "julius" },
    repository: {
      viewerPermission: "TRIAGE",
      planningStatuses: null,
      issue: {
        __typename: "Issue",
        viewerCanSetStatus: true,
        status: null,
        number: 42,
        title: "Composer loses focus",
        url: "https://github.com/acme/web/issues/42",
        author: {
          __typename: "User",
          login: "octocat",
          avatarUrl: "https://avatars/octocat",
          name: "Octo Cat",
        },
        state: "CLOSED",
        stateReason: "DUPLICATE",
        createdAt: "2026-07-01T00:00:00Z",
        updatedAt: "2026-07-03T00:00:00Z",
        closedAt: "2026-07-03T00:00:00Z",
        comments: {
          totalCount: 3,
          pageInfo: { hasPreviousPage: true, startCursor: "Y3Vyc29y" },
          nodes: [
            {
              __typename: "IssueComment",
              id: "IC_1",
              author: { __typename: "User", login: "julius", avatarUrl: "https://avatars/julius" },
              body: "Repro attached.",
              createdAt: "2026-07-02T00:00:00Z",
              url: "https://github.com/acme/web/issues/42#issuecomment-1",
              reactionGroups: [
                {
                  content: "THUMBS_UP",
                  viewerHasReacted: true,
                  reactors: {
                    totalCount: 2,
                    nodes: [
                      { __typename: "User", login: "julius" },
                      { __typename: "User", login: "theo" },
                    ],
                  },
                },
                {
                  content: "EYES",
                  viewerHasReacted: false,
                  reactors: { totalCount: 0, nodes: [] },
                },
              ],
            },
          ],
        },
        assignees: {
          pageInfo: { hasNextPage: false, endCursor: null },
          nodes: [{ login: "theo", name: null, avatarUrl: "https://avatars/julius" }],
        },
        labels: {
          pageInfo: { hasNextPage: true, endCursor: "labels-next" },
          nodes: [{ name: "bug", color: "d73a4a" }, null],
        },
        body: "Typing in the composer drops focus after a paste.",
        viewerCanUpdate: false,
        viewerCanClose: false,
        viewerCanReopen: true,
        reactionGroups: [],
        closedByPullRequestsReferences: {
          pageInfo: { hasNextPage: true, endCursor: "links-next" },
          nodes: [
            {
              number: 50,
              title: "fix(web): keep composer focus",
              url: "https://github.com/acme/web/pull/50",
              state: "MERGED",
              isDraft: false,
              repository: { nameWithOwner: "acme/web" },
            },
          ],
        },
        timelineItems: {
          nodes: [
            {
              __typename: "LabeledEvent",
              id: "LE_1",
              createdAt: "2026-07-01T01:00:00Z",
              actor: { __typename: "User", login: "theo", avatarUrl: "https://avatars/theo" },
              label: { name: "bug" },
            },
            {
              __typename: "CrossReferencedEvent",
              id: "CRE_1",
              createdAt: "2026-07-02T01:00:00Z",
              actor: { __typename: "User", login: "julius", avatarUrl: "https://avatars/julius" },
              source: {
                __typename: "PullRequest",
                number: 50,
                title: "fix(web): keep composer focus",
                url: "https://github.com/acme/web/pull/50",
                state: "MERGED",
                isDraft: false,
                repository: { nameWithOwner: "acme/web" },
              },
            },
            { __typename: "MentionedEvent", id: "ME_1", createdAt: "2026-07-02T02:00:00Z" },
            {
              __typename: "ClosedEvent",
              id: "CE_1",
              createdAt: "2026-07-03T00:00:00Z",
              actor: null,
            },
          ],
        },
      },
    },
  },
});

/** A repository GitHub has not given issue statuses yet. */
const NO_STATUSES = {
  data: {
    repository: { planningStatuses: null, issue: { viewerCanSetStatus: true, status: null } },
  },
};

const decodeVariables = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      query: Schema.String,
      variables: Schema.Record(Schema.String, Schema.Unknown),
    }),
  ),
);

function transport(httpClient: HttpClient.HttpClient, options?: { readonly appToken?: string }) {
  return GitHubAppAccess.layer.pipe(
    Layer.provideMerge(GitHubRest.layer),
    Layer.provideMerge(
      Layer.mergeAll(
        GitHubQuota.layer,
        SourceControlRateLimit.layer,
        Layer.mock(GitHubCredentials.GitHubCredentials)({
          saved: () => Effect.succeedNone,
          fingerprint: (host, token) => Effect.succeed(`${host}:${token}`),
          get: (host) =>
            Effect.succeed({
              host,
              token: Redacted.make("test-token"),
              source: "gh" as const,
              fingerprint: "test",
            }),
        }),
        Layer.mock(GitHubAppSignIn.GitHubAppSignIn)({
          enabled: options?.appToken !== undefined,
          token: () =>
            options?.appToken === undefined
              ? Effect.succeedNone
              : Effect.succeedSome(options.appToken),
          invalidate: () => Effect.void,
        }),
        Layer.succeed(HttpClient.HttpClient, httpClient),
      ),
    ),
  );
}

function tracker(onRequest: (variables: unknown) => void, templateRepository?: unknown) {
  return GitHubIssueTracker.make.pipe(
    Effect.provide(
      transport(
        HttpClient.make((request) => {
          if (request.body._tag !== "Uint8Array")
            return Effect.die("Expected a GraphQL JSON request.");
          const { query, variables } = decodeVariables(new TextDecoder().decode(request.body.body));
          const statusRead = query.includes("query IssueStatuses");
          const aliased = query.includes("_0_repository:");
          if (!statusRead) onRequest(variables);
          const body = statusRead
            ? JSON.stringify(NO_STATUSES)
            : templateRepository !== undefined
              ? JSON.stringify({
                  data: aliased
                    ? { _0_repository: templateRepository }
                    : { repository: templateRepository },
                })
              : "labelsCursor" in variables
                ? JSON.stringify({
                    data: {
                      repository: {
                        issue: {
                          labels: {
                            pageInfo: { hasNextPage: false, endCursor: null },
                            nodes: [{ name: "needs repro", color: "ffffff" }],
                          },
                          closedByPullRequestsReferences: {
                            pageInfo: { hasNextPage: false, endCursor: null },
                            nodes: [
                              {
                                number: 61,
                                title: "fix(web): restore focus after paste",
                                url: "https://github.com/acme/web/pull/61",
                                state: "OPEN",
                                isDraft: true,
                                repository: { nameWithOwner: "acme/web" },
                              },
                            ],
                          },
                        },
                      },
                    },
                  })
                : aliased
                  ? JSON.stringify({ data: aliasData(JSON.parse(DETAIL_RESPONSE).data) })
                  : DETAIL_RESPONSE;
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              new Response(body, {
                headers: { "content-type": "application/json" },
              }),
            ),
          );
        }),
      ),
    ),
  );
}

const encodeTemplateList = Schema.encodeSync(IssueTemplateList);

const decodeBody = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);

describe("GitHubIssueTracker", () => {
  it.effect("reads only the fields needed to link a GitHub issue and rejects missing issues", () =>
    Effect.gen(function* () {
      const requests: unknown[] = [];
      const target = { cwd: "/w", host: "github.com", scope: "acme/web", key: "42" };
      const url = "https://github.com/acme/web/issues/42";
      const found = yield* tracker((input) => requests.push(input), {
        issue: { number: 42, title: "Fixture issue", url },
      });
      expect(yield* runBatched(found.getIssueLink(target))).toEqual({
        displayKey: "#42",
        title: "Fixture issue",
        url,
      });

      const missing = yield* tracker((input) => requests.push(input), { issue: null });
      expect(yield* runBatched(Effect.flip(missing.getIssueLink(target)))).toMatchObject({
        reason: "not-found",
      });
      expect(requests).toEqual([
        { _0_owner: "acme", _0_name: "web", _0_number: 42 },
        { _0_owner: "acme", _0_name: "web", _0_number: 42 },
      ]);
    }),
  );

  it.effect("writes an issue lifecycle without mutating pull requests or foreign comments", () =>
    Effect.gen(function* () {
      const writes: unknown[] = [];
      let issueState: { state: string; stateReason: string | null } = {
        state: "OPEN",
        stateReason: null,
      };
      const http = HttpClient.make((request) => {
        if (request.body._tag !== "Uint8Array") return Effect.die("Expected a JSON request.");
        const text = new TextDecoder().decode(request.body.body);
        let response: unknown = {};
        if (request.url === "https://api.github.com/graphql") {
          const { query, variables } = decodeVariables(text);
          expect(request.method).toBe("POST");
          const operation = query.match(/(?:query|mutation)\s+(\w+)/)?.[1];
          if (operation === "IssueStatuses") {
            response = NO_STATUSES;
          } else if (operation === "IssueNodeId" || operation === "IssueCommentScope") {
            expect(variables).toMatchObject({ owner: "acme", name: "web" });
            const missing = variables["number"] !== 42;
            response = {
              data: {
                repository: {
                  issue: missing ? null : { id: "I_42", ...issueState },
                },
                ...(operation === "IssueCommentScope"
                  ? { node: { __typename: "IssueComment", issue: { id: "I_other" } } }
                  : {}),
              },
              ...(missing
                ? {
                    errors: [
                      {
                        type: "NOT_FOUND",
                        path: ["repository", "issue"],
                        message: `Could not resolve to an Issue with the number of ${String(variables["number"])}.`,
                      },
                    ],
                  }
                : {}),
            };
          } else {
            expect(["AddReaction", "RemoveReaction"]).toContain(operation);
            expect(variables).toEqual({ subjectId: "I_42", content: "THUMBS_UP" });
            writes.push(operation);
            response = {
              data: {
                [operation === "AddReaction" ? "addReaction" : "removeReaction"]: {
                  reaction: { content: "THUMBS_UP" },
                },
              },
            };
          }
        } else {
          const body = decodeBody(text);
          writes.push([request.method, request.url, body]);
          if (typeof body["state"] === "string") {
            issueState = {
              state: body["state"].toUpperCase(),
              stateReason:
                typeof body["state_reason"] === "string"
                  ? body["state_reason"].toUpperCase()
                  : null,
            };
          }
          if (request.url.endsWith("/issues")) {
            response = { number: 42, html_url: "https://github.com/acme/web/issues/42" };
          } else if (request.method === "PATCH" && body["title"] === "Dropped") {
            // What GitHub answers a caller without triage access: success, metadata untouched.
            response = { labels: [{ name: "Bug" }], assignees: [] };
          } else if (request.method === "PATCH") {
            response = { labels: [], assignees: [] };
          }
        }
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            new Response(JSON.stringify(response), {
              headers: { "content-type": "application/json" },
            }),
          ),
        );
      });
      const api = yield* GitHubIssueTracker.make.pipe(Effect.provide(transport(http)));
      const target = { cwd: "/w", host: "github.com", scope: "acme/web", key: "42" };
      expect(
        yield* api.create({
          ...target,
          title: "Fixture",
          body: "Body",
          labels: ["bug"],
          assignees: ["octocat"],
        }),
      ).toEqual({
        key: "42",
        displayKey: "#42",
        url: "https://github.com/acme/web/issues/42",
      });
      yield* api.comment({ ...target, body: "Comment" });
      yield* api.update({ ...target, title: "Updated", body: "Edited", labels: [], assignees: [] });
      expect(
        yield* Effect.flip(api.update({ ...target, title: "Dropped", labels: ["bug", "p1"] })),
      ).toMatchObject({ operation: "update", reason: "failed" });
      yield* api.update({ ...target, title: "Dropped", labels: ["bug"], assignees: [] });
      expect(yield* Effect.flip(api.setState({ ...target, state: "closed" }))).toMatchObject({
        operation: "setState",
        reason: "failed",
      });
      yield* api.setState({ ...target, state: "Not planned" });
      // GitHub ignores a new reason on a closed issue, so it is refused instead of sent.
      expect(
        yield* api.setState({ ...target, state: "Completed" }).pipe(Effect.result),
      ).toMatchObject({ _tag: "Failure", failure: { operation: "setState", reason: "failed" } });
      yield* api.setState({ ...target, state: "Open" });
      yield* api.setState({ ...target, state: "Duplicate" });
      yield* api.setState({ ...target, state: "Open" });
      yield* api.setReaction({ ...target, content: "thumbs-up", reacted: true });
      yield* api.setReaction({ ...target, content: "thumbs-up", reacted: false });

      const pullRequest = { ...target, key: "50" };
      expect(
        yield* api.update({ ...pullRequest, title: "Do not edit" }).pipe(Effect.result),
      ).toMatchObject({ _tag: "Failure", failure: { operation: "update", reason: "not-found" } });
      expect(
        yield* api.setState({ ...pullRequest, state: "Completed" }).pipe(Effect.result),
      ).toMatchObject({
        _tag: "Failure",
        failure: { operation: "setState", reason: "not-found" },
      });
      expect(
        yield* api.comment({ ...pullRequest, body: "Do not comment" }).pipe(Effect.result),
      ).toMatchObject({ _tag: "Failure", failure: { operation: "comment", reason: "not-found" } });
      expect(
        yield* Effect.flip(
          api.setReaction({
            ...target,
            subjectId: "IC_other",
            content: "thumbs-up",
            reacted: true,
          }),
        ),
      ).toMatchObject({ operation: "setReaction", reason: "failed" });

      expect(writes).toEqual([
        [
          "POST",
          "https://api.github.com/repos/acme/web/issues",
          { title: "Fixture", body: "Body", labels: ["bug"], assignees: ["octocat"] },
        ],
        ["POST", "https://api.github.com/repos/acme/web/issues/42/comments", { body: "Comment" }],
        [
          "PATCH",
          "https://api.github.com/repos/acme/web/issues/42",
          { title: "Updated", body: "Edited", labels: [], assignees: [] },
        ],
        [
          "PATCH",
          "https://api.github.com/repos/acme/web/issues/42",
          { title: "Dropped", labels: ["bug", "p1"] },
        ],
        [
          "PATCH",
          "https://api.github.com/repos/acme/web/issues/42",
          { title: "Dropped", labels: ["bug"], assignees: [] },
        ],
        [
          "PATCH",
          "https://api.github.com/repos/acme/web/issues/42",
          { state: "closed", state_reason: "not_planned" },
        ],
        ["PATCH", "https://api.github.com/repos/acme/web/issues/42", { state: "open" }],
        [
          "PATCH",
          "https://api.github.com/repos/acme/web/issues/42",
          { state: "closed", state_reason: "duplicate" },
        ],
        ["PATCH", "https://api.github.com/repos/acme/web/issues/42", { state: "open" }],
        "AddReaction",
        "RemoveReaction",
      ]);
    }),
  );

  it.effect("moves an issue between the repository's issue statuses", () =>
    Effect.gen(function* () {
      const status = (id: string, name: string, key: string, stateReason: string | null) => ({
        id,
        name,
        category: { key, state: stateReason === null ? "OPEN" : "CLOSED", stateReason },
      });
      const planningStatuses = {
        nodes: [
          status("IS_1", "Backlog", "backlog", null),
          status("IS_2", "In review", "started", null),
          status("IS_3", "Done", "completed", "COMPLETED"),
          status("IS_4", "Duplicate", "duplicate", "DUPLICATE"),
        ],
      };
      const fixture = JSON.parse(DETAIL_RESPONSE);
      const page = { hasNextPage: false, endCursor: null };
      Object.assign(fixture.data.repository.issue, {
        state: "OPEN",
        stateReason: null,
        labels: { pageInfo: page, nodes: [] },
        closedByPullRequestsReferences: { pageInfo: page, nodes: [] },
      });
      const writes: unknown[] = [];
      const http = HttpClient.make((request) => {
        if (request.body._tag !== "Uint8Array") return Effect.die("Expected a JSON request.");
        const text = new TextDecoder().decode(request.body.body);
        let response: unknown = {};
        if (request.url === "https://api.github.com/graphql") {
          const { query, variables } = decodeVariables(text);
          const operation = query.match(/(?:query|mutation)\s+(\w+)/)?.[1];
          if (operation === "IssueDetailWithStatus") {
            fixture.data.repository.planningStatuses = planningStatuses;
            Object.assign(fixture.data.repository.issue, {
              viewerCanSetStatus: false,
              status: planningStatuses.nodes[1],
            });
            response = { data: aliasData(fixture.data) };
          } else if (operation === "IssueStatuses") {
            response = {
              data: {
                repository: {
                  planningStatuses,
                  issue: { viewerCanSetStatus: false, status: planningStatuses.nodes[1] },
                },
              },
            };
          } else if (operation === "IssueNodeId") {
            response = {
              data: {
                repository: { issue: { id: "I_42", state: "OPEN", stateReason: null } },
              },
            };
          } else {
            writes.push([operation, variables]);
            response = { data: { setIssueStatus: { clientMutationId: null } } };
          }
        } else {
          writes.push([request.method, request.url, decodeBody(text)]);
        }
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            new Response(JSON.stringify(response), {
              headers: { "content-type": "application/json" },
            }),
          ),
        );
      });
      const api = yield* GitHubIssueTracker.make.pipe(Effect.provide(transport(http)));
      const target = { cwd: "/w", host: "github.com", scope: "acme/web", key: "42" };

      const issue = yield* runBatched(api.getIssue(target));
      expect(issue.state).toEqual({ category: "open", name: "In review" });
      expect(issue.states).toEqual([
        { category: "open", name: "Backlog" },
        { category: "open", name: "In review" },
        { category: "closed", name: "Done", closeReason: "completed" },
        { category: "closed", name: "Duplicate", closeReason: "duplicate" },
      ]);
      expect(issue.viewerPermissions.setState).toBe(false);

      yield* api.setState({ ...target, state: "Backlog" });
      // Closing as a duplicate through a status needs the original issue, so it closes over REST.
      yield* api.setState({ ...target, state: "Duplicate" });
      expect(yield* Effect.flip(api.setState({ ...target, state: "Open" }))).toMatchObject({
        operation: "setState",
        reason: "failed",
      });
      expect(writes).toEqual([
        ["SetIssueStatus", { issueId: "I_42", statusId: "IS_1" }],
        [
          "PATCH",
          "https://api.github.com/repos/acme/web/issues/42",
          { state: "closed", state_reason: "duplicate" },
        ],
      ]);
    }),
  );

  it.effect("reads and lists issues without statuses when GitHub refuses the status fields", () =>
    Effect.gen(function* () {
      const operations: string[] = [];
      const http = HttpClient.make((request) => {
        if (request.body._tag !== "Uint8Array") return Effect.die("Expected a JSON request.");
        const { query } = decodeVariables(new TextDecoder().decode(request.body.body));
        const operation = query.match(/query\s+(\w+)/)?.[1] ?? "";
        operations.push(operation);
        const page = { hasNextPage: false, endCursor: null };
        const detail = JSON.parse(DETAIL_RESPONSE);
        Object.assign(detail.data.repository.issue, {
          labels: { pageInfo: page, nodes: [] },
          closedByPullRequestsReferences: { pageInfo: page, nodes: [] },
        });
        const body =
          operation === "IssueSearchWithStatus" || operation === "IssueDetailWithStatus"
            ? {
                data: null,
                errors: [{ message: "Field 'status' doesn't exist on type 'Issue'" }],
              }
            : operation === "IssueDetail"
              ? { data: aliasData(detail.data) }
              : { data: { search: { pageInfo: page, nodes: [] } } };
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            new Response(JSON.stringify(body), {
              headers: { "content-type": "application/json" },
            }),
          ),
        );
      });
      const api = yield* GitHubIssueTracker.make.pipe(Effect.provide(transport(http)));
      const listing = yield* api.listIssues({
        cwd: "/w",
        host: "github.com",
        scope: "acme/web",
        state: "open",
        involvement: "all",
        sort: "updated",
        limit: 10,
      });
      expect(listing.items).toEqual([]);
      const issue = yield* runBatched(
        api.getIssue({
          cwd: "/w",
          host: "github.com",
          scope: "acme/web",
          key: "42",
        }),
        2,
      );
      expect(issue.key).toBe("42");
      expect(operations).toEqual([
        "IssueSearchWithStatus",
        "IssueSearch",
        "IssueDetailWithStatus",
        "IssueDetail",
      ]);
    }),
  );

  it.effect("asks search for the labels, assignee and order a listing names", () =>
    Effect.gen(function* () {
      const seen: unknown[] = [];
      const api = yield* tracker((variables) => seen.push(variables));
      // The canned answer is not a search result; only the query sent matters here.
      yield* api
        .listIssues({
          cwd: "/w",
          host: "github.com",
          scope: "acme/web",
          state: "open",
          involvement: "all",
          labels: ['needs "repro"'],
          assignee: "theo",
          sort: "created",
          limit: 10,
        })
        .pipe(Effect.exit);
      expect(seen[0]).toMatchObject({
        q: 'is:issue repo:acme/web is:open label:"needs \\"repro\\"" assignee:"theo" sort:created-desc',
      });
    }),
  );

  it.effect("offers YAML issue forms when blank issues are disabled", () =>
    Effect.gen(function* () {
      const form = {
        __typename: "Blob",
        isTruncated: false,
        text: `name: Bug report
description: Report broken behavior.
title: "[Bug]: "
labels: [bug, needs-triage]
assignees: "octocat, theo"
body:
  - type: markdown
    attributes:
      value: Search existing issues first.
  - type: checkboxes
    attributes:
      label: Before submitting
      options:
        - label: I searched existing issues.
          required: true
  - type: dropdown
    attributes:
      label: Area
      description: Which part is affected?
      options: [Web, Server]
      default: 1
    validations:
      required: true
  - type: textarea
    attributes:
      label: Steps to reproduce
      placeholder: Start the app.
  - type: input
    attributes:
      label: Version
      value: main
  - type: upload
    attributes:
      label: Supporting files
      description: Redact secrets before uploading.
`,
      };
      const config = {
        __typename: "Blob",
        isTruncated: false,
        text: '"blank_issues_enabled": false # use a template',
      };
      const repository = {
        issueTemplates: [],
        templateDirectory: {
          __typename: "Tree",
          entries: [
            { name: "config.yml", object: config },
            { name: "bug_report.yml", object: form },
            {
              name: "empty_name.yml",
              object: { ...form, text: 'name: ""\ndescription: Empty name\nbody: []' },
            },
            {
              name: "blank_name.yml",
              object: { ...form, text: 'name: "   "\ndescription: Blank name\nbody: []' },
            },
            {
              name: "invalid.yml",
              object: { ...form, text: "name: Missing required metadata\nbody: []" },
            },
          ],
        },
      };
      const api = yield* tracker(() => {}, repository);
      const input = { cwd: "/w", host: "github.com", scope: "acme/web" };
      const result = yield* api.listTemplates!(input);
      expect(encodeTemplateList(result)).toEqual(result);
      expect(result.blankIssuesEnabled).toBe(false);
      expect(result.templates).toHaveLength(1);
      expect(result.templates[0]).toMatchObject({
        key: "bug_report.yml",
        name: "Bug report",
        about: "Report broken behavior.",
        title: "[Bug]: ",
        labels: ["bug", "needs-triage"],
        assignees: ["octocat", "theo"],
      });
      expect(result.templates[0]?.body).toBe(`Search existing issues first.

### Before submitting

- [ ] I searched existing issues. (required)

### Area

Which part is affected?

Required.

Choose one:

- Web
- Server (default)

### Steps to reproduce

Example:
> Start the app.

### Version

main

### Supporting files

Redact secrets before uploading.`);
      config.isTruncated = true;
      expect(yield* Effect.flip(api.listTemplates!(input))).toMatchObject({
        reason: "failed",
        detail: "GitHub returned incomplete issue template contents.",
      });
    }),
  );

  it.effect("accepts YAML scalars and null optional keys in issue forms and config", () =>
    Effect.gen(function* () {
      const blob = (text: string) => ({ __typename: "Blob", isTruncated: false, text });
      const config = blob("blank_issues_enabled:\n");
      const form = `name: Runtime bug
description: Report a runtime bug.
title:
labels: [bug, 2.5]
assignees:
body:
  - { type: dropdown, id: , attributes: { label: Node, description: , options: [20, 3.11, false], default: 0, multiple: }, validations: { required: } }
  - { type: checkboxes, attributes: { label: Flags, options: [{ label: 20, required: true }, { label: false, required: }] } }
  - { type: input, attributes: { label: Count, placeholder: 1.5, value: 0, render: } }
  - { type: textarea, attributes: , validations: }`;
      const nonFinite =
        "name: Bad\ndescription: Bad\nbody: [{ type: input, attributes: { value: .nan } }]";
      const nullOption =
        "name: Bad\ndescription: Bad\nbody: [{ type: dropdown, attributes: { options: [20, null] } }]";
      const api = yield* tracker(() => {}, {
        issueTemplates: [],
        templateDirectory: {
          __typename: "Tree",
          entries: [
            { name: "config.yml", object: config },
            { name: "scalars.yml", object: blob(form) },
            { name: "non_finite.yml", object: blob(nonFinite) },
            { name: "null_option.yml", object: blob(nullOption) },
          ],
        },
      });
      const input = { cwd: "/w", host: "github.com", scope: "acme/web" };
      const result = yield* api.listTemplates!(input);
      expect(result).toEqual({
        blankIssuesEnabled: true,
        templates: [
          {
            key: "scalars.yml",
            name: "Runtime bug",
            about: "Report a runtime bug.",
            title: "",
            labels: ["bug", "2.5"],
            assignees: [],
            body: "### Node\n\nChoose one:\n\n- 20 (default)\n- 3.11\n- false\n\n### Flags\n\n- [ ] 20 (required)\n- [ ] false\n\n### Count\n\nExample:\n> 1.5\n\n0\n\n### textarea",
          },
        ],
      });
      config.text = 'blank_issues_enabled: "yes"\n';
      expect(yield* Effect.flip(api.listTemplates!(input))).toMatchObject({ reason: "failed" });
    }),
  );

  it.effect("maps a detail read to the neutral issue shape", () =>
    Effect.gen(function* () {
      const seen: unknown[] = [];
      const api = yield* tracker((variables) => {
        seen.push(variables);
      });
      const issue = yield* runBatched(
        api.getIssue({
          cwd: "/w",
          host: "github.com",
          scope: "acme/web",
          key: "42",
        }),
      );
      expect(seen).toEqual([
        { _0_owner: "acme", _0_name: "web", _0_number: 42 },
        {
          owner: "acme",
          name: "web",
          number: 42,
          labelsCursor: "labels-next",
          assigneesCursor: null,
          closingPullRequestsCursor: "links-next",
          withLabels: true,
          withAssignees: false,
          withClosingPullRequests: true,
        },
      ]);
      expect(issue).toMatchObject({
        key: "42",
        displayKey: "#42",
        title: "Composer loses focus",
        body: "Typing in the composer drops focus after a paste.",
        state: { category: "closed", name: "Duplicate", closeReason: "duplicate" },
        states: [
          { category: "open", name: "Open" },
          { category: "closed", name: "Completed", closeReason: "completed" },
          { category: "closed", name: "Not planned", closeReason: "not-planned" },
          { category: "closed", name: "Duplicate", closeReason: "duplicate" },
        ],
        author: {
          login: "octocat",
          name: "Octo Cat",
          avatarUrl: "https://avatars/octocat",
        },
        assignees: [{ login: "theo" }],
        labels: [
          { name: "bug", color: "d73a4a" },
          { name: "needs repro", color: "ffffff" },
        ],
        commentCount: 3,
        viewer: "julius",
        // Triage may label, assign, close and reopen; `viewerCanUpdate: false` withholds edits.
        viewerPermissions: {
          setState: true,
          edit: false,
          labels: true,
          assignees: true,
          comment: true,
        },
        commentsCursor: "Y3Vyc29y",
      });
      // The viewer is left out of `actors` and shown as "You"; an empty group is dropped.
      expect(issue.comments[0]?.reactions).toEqual([
        { content: "thumbs-up", count: 2, actors: ["theo"], viewerHasReacted: true },
      ]);
      // The closing reference wins over the cross-reference sighting of the same pull request.
      expect(issue.linkedPullRequests).toEqual([
        {
          repository: "acme/web",
          number: 50,
          title: "fix(web): keep composer focus",
          url: "https://github.com/acme/web/pull/50",
          state: "merged",
          isDraft: false,
          closesIssue: true,
        },
        // A closing reference past the first page, with no timeline sighting, still shows.
        {
          repository: "acme/web",
          number: 61,
          title: "fix(web): restore focus after paste",
          url: "https://github.com/acme/web/pull/61",
          state: "open",
          isDraft: true,
          closesIssue: true,
        },
      ]);
      // An event kind this page has no vocabulary for is dropped rather than guessed at.
      expect(issue.events.map((event) => [event.kind, event.detail])).toEqual([
        ["labeled", "bug"],
        ["referenced", "acme/web#50"],
        ["closed", null],
      ]);
      // A cross-reference keeps what a surface needs to open its source, not only a label.
      expect(issue.events.find((event) => event.kind === "referenced")).toMatchObject({
        reference: {
          repository: "acme/web",
          number: 50,
          kind: "pull-request",
          url: "https://github.com/acme/web/pull/50",
        },
      });
    }),
  );

  it.effect(
    "batches detail and link reads with chunking, NOT_FOUND isolation, status fallback, and credential separation",
    () =>
      Effect.gen(function* () {
        const page = { hasNextPage: false, endCursor: null };
        const makeDetailSlice = (number: number, paginated = false) => {
          const parsed = JSON.parse(DETAIL_RESPONSE).data;
          Object.assign(parsed.repository.issue, {
            number,
            title: `Issue #${number}`,
            url: `https://github.com/acme/web/issues/${number}`,
            ...(paginated
              ? {}
              : {
                  labels: { pageInfo: page, nodes: [{ name: "bug", color: "d73a4a" }] },
                  closedByPullRequestsReferences: { pageInfo: page, nodes: [] },
                }),
          });
          return parsed as Record<string, unknown>;
        };
        const aliasedResponse = (
          variables: Record<string, unknown>,
          onSlice: (
            index: number,
            number: number,
          ) => {
            readonly data: Record<string, unknown>;
            readonly error?: Record<string, unknown>;
          },
        ) => {
          const data: Record<string, unknown> = {};
          const errors: Array<Record<string, unknown>> = [];
          for (let index = 0; `_${index}_number` in variables; index++) {
            const slice = onSlice(index, Number(variables[`_${index}_number`]));
            Object.assign(data, slice.data);
            if (slice.error !== undefined) errors.push(slice.error);
          }
          return errors.length > 0 ? { data, errors } : { data };
        };

        const batches: Array<{
          readonly op: string;
          readonly size: number;
          readonly auth: string | undefined;
        }> = [];
        let refuseStatus = false;
        const http = HttpClient.make((request) => {
          if (request.url.endsWith("/user/installations?per_page=100&page=1")) {
            return jsonResponse(request, {
              installations: [
                { id: 1, repository_selection: "selected", account: { login: "acme" } },
              ],
            });
          }
          if (request.url.endsWith("/user/installations/1/repositories?per_page=100&page=1")) {
            return jsonResponse(request, { repositories: [{ full_name: "acme/web" }] });
          }
          if (request.body._tag !== "Uint8Array") return Effect.die("Expected a JSON request.");
          const { query, variables } = decodeVariables(new TextDecoder().decode(request.body.body));
          const op = query.match(/query\s+(\w+)/)?.[1] ?? "";
          let size = 0;
          while (`_${size}_number` in variables) size++;
          batches.push({ op, size, auth: request.headers["authorization"] });

          if (op === "IssueDetailWithStatus" && refuseStatus) {
            return jsonResponse(request, {
              data: null,
              errors: [{ message: "Field 'status' doesn't exist on type 'Issue'" }],
            });
          }
          if (op === "IssueDetailWithStatus" || op === "IssueDetail") {
            return jsonResponse(
              request,
              aliasedResponse(variables, (index, number) =>
                number === 999
                  ? {
                      data: {
                        [`_${index}_viewer`]: { login: "julius" },
                        [`_${index}_repository`]: {
                          viewerPermission: "TRIAGE",
                          planningStatuses: null,
                          issue: null,
                        },
                      },
                      error: {
                        type: "NOT_FOUND",
                        path: [`_${index}_repository`, "issue"],
                        message: "Could not resolve to an Issue with the number of 999.",
                      },
                    }
                  : { data: aliasData(makeDetailSlice(number, number === 42), index) },
              ),
            );
          }
          if (op === "IssueCollections") {
            return jsonResponse(request, {
              data: {
                repository: {
                  issue: {
                    labels: { pageInfo: page, nodes: [{ name: "needs repro", color: "ffffff" }] },
                    closedByPullRequestsReferences: { pageInfo: page, nodes: [] },
                  },
                },
              },
            });
          }
          return jsonResponse(
            request,
            aliasedResponse(variables, (index, number) =>
              number === 999
                ? {
                    data: { [`_${index}_repository`]: { issue: null } },
                    error: {
                      type: "NOT_FOUND",
                      path: [`_${index}_repository`, "issue"],
                      message: "Could not resolve to an Issue with the number of 999.",
                    },
                  }
                : {
                    data: {
                      [`_${index}_repository`]: {
                        issue: {
                          number,
                          title: `Link #${number}`,
                          url: `https://github.com/acme/web/issues/${number}`,
                        },
                      },
                    },
                  },
            ),
          );
        });

        const api = yield* GitHubIssueTracker.make.pipe(
          Effect.provide(transport(http, { appToken: "app-token" })),
        );
        const base = { cwd: "/w", host: "github.com", scope: "acme/web" };

        // 9 concurrent reads chunk into 8 + 1 aliases while isolating NOT_FOUND and paginating #42.
        const detailKeys = ["42", "43", "44", "45", "46", "47", "48", "999", "49"];
        const detailResults = yield* runBatched(
          Effect.forEach(detailKeys, (key) => api.getIssue({ ...base, key }).pipe(Effect.result), {
            concurrency: "unbounded",
          }),
        );
        expect(
          Result.isSuccess(detailResults[0]!) &&
            detailResults[0].success.labels.map((label) => label.name),
        ).toEqual(["bug", "needs repro"]);
        expect(Result.isFailure(detailResults[7]!) && detailResults[7].failure.reason).toBe(
          "not-found",
        );
        expect(Result.isSuccess(detailResults[8]!) && detailResults[8].success.title).toBe(
          "Issue #49",
        );
        const detailBatches = batches.filter((entry) => entry.op === "IssueDetailWithStatus");
        expect(detailBatches.map((entry) => entry.size).toSorted((a, b) => a - b)).toEqual([1, 8]);
        expect(batches.filter((entry) => entry.op === "IssueCollections")).toHaveLength(1);

        // Concurrent link reads batch into one request (and separate App vs personal credentials).
        batches.length = 0;
        const linkResults = yield* runBatched(
          Effect.all(
            [
              api.getIssueLink!({ ...base, key: "42" }).pipe(Effect.result),
              api.getIssueLink!({ ...base, key: "999" }).pipe(Effect.result),
              api.getIssueLink!({ ...base, scope: "other/private", key: "7" }).pipe(Effect.result),
            ],
            { concurrency: "unbounded" },
          ),
        );
        expect(Result.isSuccess(linkResults[0]!) && linkResults[0].success.title).toBe("Link #42");
        expect(Result.isFailure(linkResults[1]!) && linkResults[1].failure.reason).toBe(
          "not-found",
        );
        expect(Result.isSuccess(linkResults[2]!) && linkResults[2].success.title).toBe("Link #7");
        expect(
          batches
            .map(({ op, size, auth }) => [op, size, auth])
            .toSorted((a, b) => String(a[2]).localeCompare(String(b[2]))),
        ).toEqual([
          ["IssueLinkMetadata", 2, "Bearer app-token"],
          ["IssueLinkMetadata", 1, "Bearer test-token"],
        ]);

        // Status refusal coalesces all slices into one fallback IssueDetail batch.
        batches.length = 0;
        refuseStatus = true;
        const fallbackResults = yield* runBatched(
          Effect.forEach(["51", "52"], (key) => api.getIssue({ ...base, key }), {
            concurrency: "unbounded",
          }),
          2,
        );
        expect(fallbackResults.map((item) => item.key)).toEqual(["51", "52"]);
        expect(batches.map(({ op, size }) => [op, size])).toEqual([
          ["IssueDetailWithStatus", 2],
          ["IssueDetail", 2],
        ]);
      }),
  );
});
