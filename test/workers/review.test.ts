import { env } from "cloudflare:test";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createApiKey, createDeviceSession } from "../../worker/lib/auth";
import { encryptJson, hashPassword } from "../../worker/lib/crypto";
import { migrate } from "../../worker/lib/migrate";
import { getProvider } from "../../worker/providers/registry";
import type { Provider } from "../../worker/providers/types";
import { PublishWorkflow } from "../../worker/workflow";
import { makeCall, type AppClient } from "./app-helpers";
import { countingD1 } from "./d1-counter";

// "Needs review" flag of posts: who sets and clears it, the filter, workspace isolation, and that it never changes
// publishing. Uses PUBLISH_DB (storage is isolated per test file) and a fake Workflows binding that records instances.

const HOUR = 60 * 60 * 1000;
const T0 = Date.now();

const started: Array<{ id: string; params: { postId: string; revision: number } }> = [];
const terminated: string[] = [];
const handle = (id: string) => ({ id, status: async () => ({ status: "waiting" }), terminate: async () => void terminated.push(id) });
const workflows = {
  create: async (o: any) => (started.push(o), handle(o.id)),
  createBatch: async (list: any[]) => (started.push(...list), list.map((o) => handle(o.id))),
  get: async (id: string) => handle(id),
};

const { db: DB, count } = countingD1(env.PUBLISH_DB);
const E = { ...env, DB, PUBLISH_WORKFLOW: workflows, DEMO_MODE: "false" } as unknown as Env;
const call = makeCall(E);
const run = (sql: string, ...binds: unknown[]) => DB.prepare(sql).bind(...binds).run();
const rowOf = (id: string) => DB.prepare("SELECT * FROM posts WHERE id = ?").bind(id).first<any>();

let owner: AppClient; // web session
let device: AppClient; // iOS device token
let key: AppClient; // API key
let viewer: AppClient;
let other: AppClient; // owner of another workspace

async function mcp(name: string, args: unknown) {
  const res = await call(key, "/mcp", { body: { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } } });
  expect(res.status, res.text).toBe(200);
  const text = res.json.result.content[0].text as string;
  return { isError: !!res.json.result.isError, text };
}

/** Creates posts (one scheduled in an hour on acc_a by default) and returns them. */
async function create(client: AppClient, body: Record<string, unknown> = {}, accounts = ["acc_a"]) {
  const res = await call(client, "/api/posts", {
    body: { scheduledAt: T0 + HOUR, posts: accounts.map((accountId) => ({ accountId, content: "Hello" })), ...body },
  });
  expect(res.status, res.text).toBe(201);
  return res.json as any[];
}

/** Runs the publish workflow of a post with a fake step runner. */
async function publish(postId: string, revision: number) {
  const step = {
    do: async (_: string, a: any, b?: any) => (typeof a === "function" ? a : b)(),
    sleep: async () => {},
    sleepUntil: async () => {},
  };
  const w = Object.create(PublishWorkflow.prototype) as PublishWorkflow;
  (w as any).env = E;
  return w.run({ payload: { postId, revision }, timestamp: new Date(), instanceId: `${postId}-${revision}` } as any, step as any);
}

afterEach(() => {
  vi.restoreAllMocks();
});

beforeAll(async () => {
  // Migration 0025 on a database that already has posts.
  await migrate(DB, (n) => n < "0025");
  await DB.batch([
    DB.prepare("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws_a', 'A', ?1, ?1), ('ws_b', 'B', ?1, ?1)").bind(T0),
    ...(await Promise.all(
      ["owner", "viewer", "other"].map(async (id) =>
        DB.prepare(
          "INSERT INTO users (id, email, name, password_hash, role_id, status, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, 'role_instance_member', 'active', ?5, ?5)",
        ).bind(`usr_${id}`, `${id}@review.test`, id, await hashPassword("password123"), T0),
      ),
    )),
    DB.prepare(
      "INSERT INTO workspace_members (workspace_id, user_id, role_id, created_at) VALUES ('ws_a', 'usr_owner', 'role_ws_owner', ?1), ('ws_a', 'usr_viewer', 'role_ws_viewer', ?1), ('ws_b', 'usr_other', 'role_ws_owner', ?1)",
    ).bind(T0),
  ]);
  for (const [id, ws] of [["acc_a", "ws_a"], ["acc_a2", "ws_a"], ["acc_b", "ws_b"]]) {
    await run(
      `INSERT INTO accounts (id, provider, external_id, name, credentials_enc, meta, status, created_at, updated_at, workspace_id)
       VALUES (?1, 'webhook', ?1, ?1, ?2, '{}', 'active', ?3, ?3, ?4)`,
      id,
      await encryptJson(E, { url: "https://hook.example.com/x" }),
      T0,
      ws,
    );
  }
  await run(
    `INSERT INTO posts (id, group_id, account_id, status, content, media, settings, thread, attempts, revision, created_at, updated_at, workspace_id)
     VALUES ('pst_old', 'grp_old', 'acc_a', 'draft', 'Old', '[]', '{}', '[]', 0, 0, ?1, ?1, 'ws_a')`,
    T0,
  );
  await migrate(DB);

  const login = async (id: string, ws: string, ip: string): Promise<AppClient> => {
    const res = await call(null, "/api/auth/login", { body: { email: `${id}@review.test`, password: "password123" }, headers: { "cf-connecting-ip": ip } });
    expect(res.status, res.text).toBe(200);
    return { cookie: res.cookie, ws };
  };
  owner = await login("owner", "ws_a", "10.25.0.1");
  viewer = await login("viewer", "ws_a", "10.25.0.2");
  other = await login("other", "ws_b", "10.25.0.3");
  device = { token: (await createDeviceSession(DB, "usr_owner", "ws_a", "iPhone")).token, ws: "ws_a" };
  key = { token: (await createApiKey(E, "Agent", "usr_owner", "ws_a")).token };
});

describe("setting the flag", () => {
  it("posts from before the migration are not flagged", async () => {
    expect((await call(owner, "/api/posts/pst_old")).json.needsReview).toBe(false);
  });

  it("defaults to false and is set on every post of the request, with no extra D1 round trip", async () => {
    await call(key, "/api/posts"); // the first use of a key in a minute records it (one more query)
    count.reset();
    const [plain] = await create(key);
    const calls = count.calls;
    expect(plain.needsReview).toBe(false);

    count.reset();
    const flagged = await create(key, { needsReview: true }, ["acc_a", "acc_a2"]);
    expect(count.calls).toBe(calls);
    expect(flagged.map((p) => [p.needsReview, p.status])).toEqual([[true, "scheduled"], [true, "scheduled"]]);
    expect((await call(key, `/api/posts/${flagged[0].id}`)).json.needsReview).toBe(true);
    expect((await create(owner, { needsReview: true, scheduledAt: null }))[0]).toMatchObject({ needsReview: true, status: "draft" });
  });

  it("refuses anything but a boolean", async () => {
    const res = await call(key, "/api/posts", { body: { scheduledAt: null, needsReview: "yes", posts: [{ accountId: "acc_a", content: "x" }] } });
    expect(res.status).toBe(400);
    expect(res.json.error).toMatch(/needsReview/);
  });

  it("MCP create_post takes it, update_post cannot clear it", async () => {
    const created = await mcp("create_post", { accounts: [{ accountId: "acc_a" }], content: "From an agent", scheduledAt: null, needsReview: true });
    const [p] = JSON.parse(created.text);
    expect(p.needsReview).toBe(true);
    const plain = await mcp("create_post", { accounts: [{ accountId: "acc_a" }], content: "From an agent", scheduledAt: null });
    expect(JSON.parse(plain.text)[0].needsReview).toBe(false);

    expect((await mcp("update_post", { id: p.id, content: "Edited" })).isError).toBe(false);
    expect(await rowOf(p.id)).toMatchObject({ content: "Edited", needs_review: 1 });
    expect(await mcp("update_post", { id: p.id, needsReview: false })).toMatchObject({ isError: true, text: expect.stringMatching(/signed-in person/) });
    expect((await rowOf(p.id)).needs_review).toBe(1);
  });
});

describe("GET /posts?needsReview", () => {
  it("filters, combines with other filters and stays in the workspace", async () => {
    const [flagged] = await create(key, { needsReview: true });
    const [plain] = await create(key);
    const [foreign] = await create(other, { needsReview: true }, ["acc_b"]);
    const ids = async (q: string) => ((await call(key, `/api/posts?${q}`)).json as any[]).map((p) => p.id);

    const yes = await ids("needsReview=true");
    expect(yes).toContain(flagged.id);
    expect(yes).not.toContain(plain.id);
    expect(yes).not.toContain(foreign.id);
    const no = await ids("needsReview=false");
    expect(no).toEqual(expect.arrayContaining([plain.id, "pst_old"]));
    expect(no).not.toContain(flagged.id);
    expect(await ids("")).toEqual(expect.arrayContaining([flagged.id, plain.id]));
    expect(await ids(`needsReview=true&groupId=${flagged.groupId}`)).toEqual([flagged.id]);
    expect(await ids("needsReview=true&status=published")).toEqual([]);
    expect((await call(key, "/api/posts?needsReview=maybe")).status).toBe(400);
  });
});

describe("POST /posts/:id/review", () => {
  it("clears the flag for a web session and a device token, without touching the schedule", async () => {
    for (const client of [owner, device]) {
      const [p] = await create(key, { needsReview: true });
      const before = await rowOf(p.id);
      const jobs = started.length;
      const stopped = terminated.length;
      const res = await call(client, `/api/posts/${p.id}/review`, { method: "POST" });
      expect(res.status, res.text).toBe(200);
      expect(res.json).toMatchObject({ id: p.id, needsReview: false, status: "scheduled", scheduledAt: p.scheduledAt });
      expect(await rowOf(p.id)).toEqual({ ...before, needs_review: 0 });
      expect([started.length, terminated.length]).toEqual([jobs, stopped]);
      const logs = async () => ((await call(owner, `/api/posts/${p.id}`)).json.logs as any[]).filter((l) => l.message === "Marked as reviewed by owner");
      expect(await logs()).toHaveLength(1);
      // Again: nothing to do.
      expect((await call(client, `/api/posts/${p.id}/review`, { method: "POST" })).status).toBe(200);
      expect(await logs()).toHaveLength(1);
    }
  });

  it("answers 403 to API keys and to members who cannot edit posts", async () => {
    const [p] = await create(key, { needsReview: true });
    for (const client of [key, viewer]) expect((await call(client, `/api/posts/${p.id}/review`, { method: "POST" })).status).toBe(403);
    expect((await rowOf(p.id)).needs_review).toBe(1);
  });

  it("answers 404 for unknown posts and posts of other workspaces", async () => {
    const [p] = await create(key, { needsReview: true });
    const [foreign] = await create(other, { needsReview: true }, ["acc_b"]);
    expect((await call(other, `/api/posts/${p.id}/review`, { method: "POST" })).status).toBe(404);
    expect((await call(owner, "/api/posts/pst_nope/review", { method: "POST" })).status).toBe(404);
    // An API key does not learn that the post exists either.
    expect((await call(key, `/api/posts/${foreign.id}/review`, { method: "POST" })).status).toBe(404);
    expect((await call(key, `/api/posts/${foreign.id}`, { method: "PATCH", body: { needsReview: false } })).status).toBe(404);
    expect((await rowOf(p.id)).needs_review).toBe(1);
    expect((await rowOf(foreign.id)).needs_review).toBe(1);
  });
});

describe("PATCH /posts/:id", () => {
  it("an edit saved by a signed-in person clears the flag", async () => {
    for (const client of [owner, device]) {
      const [p] = await create(key, { needsReview: true });
      const res = await call(client, `/api/posts/${p.id}`, { method: "PATCH", body: { content: "Better" } });
      expect(res.status, res.text).toBe(200);
      expect(res.json).toMatchObject({ content: "Better", needsReview: false, status: "scheduled" });
    }
  });

  it("a refused edit keeps it", async () => {
    const [p] = await create(key, { needsReview: true });
    expect((await call(owner, `/api/posts/${p.id}`, { method: "PATCH", body: { scheduledAt: "not a date" } })).status).toBe(400);
    expect((await rowOf(p.id)).needs_review).toBe(1);
  });

  it("an API key edits flagged posts freely and leaves the flag as it is", async () => {
    const [flagged] = await create(key, { needsReview: true });
    const res = await call(key, `/api/posts/${flagged.id}`, { method: "PATCH", body: { content: "Typo fixed", scheduledAt: T0 + 2 * HOUR } });
    expect(res.status, res.text).toBe(200);
    expect(res.json).toMatchObject({ content: "Typo fixed", scheduledAt: T0 + 2 * HOUR, needsReview: true });

    const [plain] = await create(key);
    expect((await call(key, `/api/posts/${plain.id}`, { method: "PATCH", body: { content: "Same" } })).json.needsReview).toBe(false);
    // Nothing to clear: not an error. Flagging it is allowed.
    expect((await call(key, `/api/posts/${plain.id}`, { method: "PATCH", body: { needsReview: false } })).status).toBe(200);
    expect((await call(key, `/api/posts/${plain.id}`, { method: "PATCH", body: { needsReview: true } })).json.needsReview).toBe(true);
  });

  it("answers 403 to an API key that tries to clear it, and saves nothing", async () => {
    const [p] = await create(key, { needsReview: true });
    const res = await call(key, `/api/posts/${p.id}`, { method: "PATCH", body: { content: "Sneaky", needsReview: false } });
    expect(res.status).toBe(403);
    expect(await rowOf(p.id)).toMatchObject({ content: "Hello", needs_review: 1, revision: 0 });
  });
});

describe("publishing", () => {
  it("a flagged post gets its workflow and is published like any other, and can still be reviewed", async () => {
    const hook = getProvider("webhook") as Provider;
    const sent = vi.spyOn(hook, "publish").mockResolvedValue({ status: "published", externalId: "ext_1", url: "https://example.com/p/1" });
    for (const needsReview of [false, true]) {
      const [p] = await create(key, { scheduledAt: "now", needsReview });
      expect(started.filter((s) => s.params.postId === p.id)).toEqual([{ id: `${p.id}-0`, params: { postId: p.id, revision: 0 } }]);
      expect(await publish(p.id, 0)).toMatchObject({ published: true, externalId: "ext_1" });
      expect((await call(key, `/api/posts/${p.id}`)).json).toMatchObject({ status: "published", needsReview });
      if (!needsReview) continue;
      const res = await call(owner, `/api/posts/${p.id}/review`, { method: "POST" });
      expect(res.json).toMatchObject({ status: "published", needsReview: false, externalUrl: "https://example.com/p/1" });
    }
    expect(sent).toHaveBeenCalledTimes(2);
  });

  it("reviewing a waiting post keeps its workflow valid", async () => {
    const hook = getProvider("webhook") as Provider;
    vi.spyOn(hook, "publish").mockResolvedValue({ status: "published", externalId: "ext_2" });
    const [p] = await create(key, { scheduledAt: "now", needsReview: true });
    expect((await call(owner, `/api/posts/${p.id}/review`, { method: "POST" })).status).toBe(200);
    expect(await publish(p.id, 0)).toMatchObject({ published: true });
  });
});
