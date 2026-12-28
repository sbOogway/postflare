import { createExecutionContext, createScheduledController, env, waitOnExecutionContext } from "cloudflare:test";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import worker, { callbackTick, DAILY_CRON, FREQUENT_CRON, METRICS_CRON, TICK_CRON } from "../../worker/index";
import { encryptJson, hashPassword } from "../../worker/lib/crypto";
import { migrate } from "../../worker/lib/migrate";
import { recoverStuckPosts } from "../../worker/lib/posts";
import { MAX_ATTEMPTS, RETRY_DELAYS, retryStatusCallbacks, signStatusCallback } from "../../worker/lib/status-callbacks";
import { removeAccounts } from "../../worker/lib/accounts";
import { deleteWorkspace } from "../../worker/lib/users";
import { ProviderError } from "../../worker/providers/errors";
import { getProvider } from "../../worker/providers/registry";
import type { Provider } from "../../worker/providers/types";
import { PublishWorkflow } from "../../worker/workflow";
import { countingD1 } from "./d1-counter";
import { ORIGIN, sessionCookie, type CallOptions, type Client } from "./helpers";

// Status callbacks (worker/lib/status-callbacks.ts): signed POSTs when a post is published, fails or needs a check.
// Own D1 (STATUS_CALLBACKS_DB); every endpoint is mocked through globalThis.fetch.

const { db: DB, count } = countingD1(env.STATUS_CALLBACKS_DB);
const statuses = new Map<string, string>();
const instance = (id: string) => ({ id, status: async () => ({ status: statuses.get(id) ?? "running" }), terminate: async () => {} });
const E = {
  ...env,
  DB,
  DEMO_MODE: "false",
  PUBLISH_WORKFLOW: { create: async (o: { id: string }) => instance(o.id), createBatch: async () => [], get: async (id: string) => instance(id) },
} as unknown as Env;

const MINUTE = 60_000;
const PW = "password123";
const run = (sql: string, ...binds: unknown[]) => DB.prepare(sql).bind(...binds).run();
const one = <T = any>(sql: string, ...binds: unknown[]) => DB.prepare(sql).bind(...binds).first<T>();
const all = async (sql: string, ...binds: unknown[]) => (await DB.prepare(sql).bind(...binds).all<any>()).results;
const deliveries = (postId: string) => all("SELECT * FROM status_callback_deliveries WHERE post_id = ? ORDER BY created_at, callback_id", postId);
const postRow = (id: string) => one("SELECT * FROM posts WHERE id = ?", id);

async function call(client: Client | null, path: string, opts: CallOptions = {}) {
  const headers: Record<string, string> = { ...(opts.headers ?? {}) };
  if (client?.cookie) headers.cookie = client.cookie;
  if (client?.key) headers.authorization = `Bearer ${client.key}`;
  if (client?.ws) headers["x-workspace-id"] = client.ws;
  let body: BodyInit | undefined = opts.raw;
  if (opts.body !== undefined) {
    headers["content-type"] = "application/json";
    body = JSON.stringify(opts.body);
  }
  const ctx = createExecutionContext();
  const res = await worker.fetch!(new Request(`${ORIGIN}${path}`, { method: opts.method ?? (body ? "POST" : "GET"), headers, body }) as any, E, ctx);
  await waitOnExecutionContext(ctx);
  const text = await res.text();
  let json: any = null;
  try {
    json = JSON.parse(text);
  } catch {}
  return { status: res.status, json, text, headers: res.headers };
}

async function cron(expr: string, at: number) {
  const ctx = createExecutionContext();
  await worker.scheduled!(createScheduledController({ cron: expr, scheduledTime: at }), E, ctx);
  await waitOnExecutionContext(ctx);
}

interface Sent {
  url: string;
  headers: Record<string, string>;
  body: string;
  redirect: string | undefined;
}
let sent: Sent[] = [];
/** Answers of the endpoints, by URL (default 204). */
const answers = new Map<string, () => Response | Promise<Response>>();

const hook = getProvider("webhook") as Provider;

/** Runs the workflow with a fake step runner. `cached` = results of steps completed before (replayed by name). */
async function runWorkflow(postId: string, cached: Record<string, unknown> = {}) {
  const names: string[] = [];
  const step = {
    do: async (name: string, a: any, b?: any) => {
      names.push(name);
      if (name in cached) return cached[name];
      return JSON.parse(JSON.stringify((await (typeof a === "function" ? a : b)()) ?? null));
    },
    sleep: async () => {},
    sleepUntil: async () => {},
  };
  const w = Object.create(PublishWorkflow.prototype) as PublishWorkflow;
  (w as any).env = E;
  const result = await w.run({ payload: { postId, revision: 0 }, timestamp: new Date(), instanceId: `${postId}-0` } as any, step as any);
  return { result, names };
}

async function post(id: string, ws: string, accountId: string, opts: { status?: string; updatedAt?: number; workflowId?: string } = {}) {
  const t = Date.now();
  await run(
    `INSERT INTO posts (id, group_id, account_id, status, scheduled_at, content, media, settings, thread, attempts, revision, workflow_id, created_at, updated_at, workspace_id)
     VALUES (?, ?, ?, ?, ?, 'Hello', '[]', '{}', '[]', 0, 0, ?, ?, ?, ?)`,
    id,
    `grp_${id}`,
    accountId,
    opts.status ?? "scheduled",
    t - 1000,
    opts.workflowId ?? null,
    t,
    opts.updatedAt ?? t,
    ws,
  );
}

async function account(id: string, ws: string) {
  const t = Date.now();
  await run(
    `INSERT INTO accounts (id, provider, external_id, name, credentials_enc, meta, status, created_at, updated_at, workspace_id) VALUES (?, 'webhook', ?, ?, ?, '{}', 'active', ?, ?, ?)`,
    id,
    `ext_${id}`,
    id,
    await encryptJson(E, { url: "https://publish.example.com/x" }),
    t,
    t,
    ws,
  );
}

async function login(email: string, ws: string, ip: string): Promise<Client> {
  const res = await call(null, "/api/auth/login", { body: { email, password: PW }, headers: { "cf-connecting-ip": ip } });
  expect(res.status, res.text).toBe(200);
  return { cookie: sessionCookie(res.headers)!, ws };
}

/** Creates an endpoint through the API. */
async function endpoint(client: Client, url: string) {
  const res = await call(client, "/api/status-callbacks", { body: { url } });
  expect(res.status, res.text).toBe(201);
  return res.json as { id: string; url: string; secret: string };
}

/** Makes every waiting delivery of a post due, as if its backoff had passed. */
const makeDue = (postId: string) => run("UPDATE status_callback_deliveries SET next_attempt_at = 0 WHERE post_id = ? AND status = 'pending'", postId);

const URL_A = "https://receiver.example.com/a";
const URL_B = "https://receiver.example.com/b";
let owner: Client;
let editor: Client;
let other: Client;
let a: { id: string; url: string; secret: string };

beforeAll(async () => {
  await call(null, "/api/auth/status"); // applies migrations
  const t = Date.now();
  const hash = await hashPassword(PW);
  const user = (id: string) =>
    DB.prepare("INSERT INTO users (id, email, name, password_hash, role_id, status, created_at, updated_at) VALUES (?, ?, ?, ?, 'role_instance_member', 'active', ?, ?)").bind(id, `${id}@example.com`, id, hash, t, t);
  await DB.batch([
    user("owner"),
    user("editor"),
    user("other"),
    DB.prepare("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws_a', 'A', ?1, ?1), ('ws_b', 'B', ?1, ?1), ('ws_none', 'None', ?1, ?1), ('ws_gone', 'Gone', ?1, ?1)").bind(t),
    DB.prepare("INSERT INTO workspaces (id, name, created_at, updated_at, is_demo) VALUES ('ws_demo', 'Demo', ?1, ?1, 1)").bind(t),
    DB.prepare(
      `INSERT INTO workspace_members (workspace_id, user_id, role_id, created_at) VALUES ('ws_a', 'owner', 'role_ws_owner', 1), ('ws_demo', 'owner', 'role_ws_owner', 2), ('ws_gone', 'owner', 'role_ws_owner', 3),
       ('ws_a', 'editor', 'role_ws_editor', 1), ('ws_b', 'other', 'role_ws_owner', 1)`,
    ),
  ]);
  for (const ws of ["a", "b", "none", "gone", "demo"]) await account(`acc_${ws}`, `ws_${ws}`);
  owner = await login("owner@example.com", "ws_a", "10.8.0.1");
  editor = await login("editor@example.com", "ws_a", "10.8.0.2");
  other = await login("other@example.com", "ws_b", "10.8.0.3");
  await call(owner, "/api/settings"); // stores the public URL workflows use
  a = await endpoint(owner, URL_A);
});

beforeEach(() => {
  sent = [];
  answers.clear();
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
    const req = new Request(input as any, init);
    sent.push({ url: req.url, headers: Object.fromEntries(req.headers), body: await req.text(), redirect: init?.redirect });
    return (await answers.get(req.url)?.()) ?? new Response(null, { status: 204 });
  });
  vi.spyOn(hook, "publish").mockResolvedValue({ status: "published", externalId: "x1", url: "https://example.com/p/1" });
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe("signature", () => {
  it("matches a known HMAC-SHA256 of `timestamp.body`", async () => {
    // printf '%s' '1700000000.{"id":"evt_1"}' | openssl dgst -sha256 -hmac pfcs_test
    expect(await signStatusCallback("pfcs_test", 1700000000, '{"id":"evt_1"}')).toBe("v1=d66c531b2609e028124e9be523773c436a37aea15cf12485278a0e0eece38e9f");
  });

  it("a receiver can verify the sender, and a changed body or timestamp does not verify", async () => {
    await post("p_sig", "ws_a", "acc_a");
    await runWorkflow("p_sig");
    expect(sent).toHaveLength(1);
    const { headers, body, redirect } = sent[0];
    // The receiver of docs/api.md.
    const verify = async (secret: string, timestamp: string, text: string) => {
      const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
      const signature = headers["x-postflare-signature"].replace(/^v1=/, "");
      const bytes = Uint8Array.from(signature.match(/../g)!, (h) => parseInt(h, 16));
      return crypto.subtle.verify("HMAC", key, bytes, new TextEncoder().encode(`${timestamp}.${text}`));
    };
    const ts = headers["x-postflare-timestamp"];
    expect(Math.abs(Number(ts) - Date.now() / 1000)).toBeLessThan(60);
    expect(await verify(a.secret, ts, body)).toBe(true);
    expect(await verify(a.secret, ts, body.replace("published", "failed"))).toBe(false);
    expect(await verify(a.secret, String(Number(ts) + 1), body)).toBe(false);
    expect(await verify("pfcs_other", ts, body)).toBe(false);
    expect(headers).toMatchObject({ "content-type": "application/json", "x-postflare-event": "post.published", "x-postflare-event-id": JSON.parse(body).id });
    expect(redirect).toBe("manual");
  });
});

describe("events", () => {
  it("published: one event with the documented payload; the delivery is settled", async () => {
    await post("p_pub", "ws_a", "acc_a");
    const { result, names } = await runWorkflow("p_pub");
    expect(result).toMatchObject({ published: true });
    expect(names.filter((n) => n === "status callbacks")).toHaveLength(1);
    const row = await postRow("p_pub");
    expect(sent.map((s) => s.url)).toEqual([URL_A]);
    expect(JSON.parse(sent[0].body)).toEqual({
      id: "evt_p_pub_0_published",
      type: "post.published",
      createdAt: row.updated_at,
      post: { id: "p_pub", accountId: "acc_a", status: "published", scheduledAt: row.scheduled_at, publishedAt: row.published_at, externalId: "x1", externalUrl: "https://example.com/p/1", error: null },
    });
    expect(await deliveries("p_pub")).toMatchObject([{ status: "delivered", attempts: 1, response_status: 204, error: null, workspace_id: "ws_a" }]);
    // Nothing left for the cron, even once the lease is over.
    await run("UPDATE status_callback_deliveries SET next_attempt_at = 0 WHERE post_id = 'p_pub'");
    await retryStatusCallbacks(E);
    expect(sent).toHaveLength(1);
  });

  it("a scheduled YouTube upload is published at once, with publishedAt in the future", async () => {
    const liveAt = Date.now() + 86_400_000;
    vi.spyOn(hook, "publish").mockResolvedValue({ status: "published", externalId: "vid", liveAt });
    await post("p_live", "ws_a", "acc_a");
    await runWorkflow("p_live");
    expect(JSON.parse(sent[0].body)).toMatchObject({ type: "post.published", post: { status: "published", publishedAt: liveAt } });
  });

  it("failed and needs_check", async () => {
    vi.spyOn(hook, "publish").mockRejectedValue(new ProviderError("Text too long", "invalid"));
    await post("p_fail", "ws_a", "acc_a");
    expect((await runWorkflow("p_fail")).result).toEqual({ failed: true });
    vi.spyOn(hook, "publish").mockRejectedValue(new ProviderError("socket hang up", "ambiguous"));
    await post("p_check", "ws_a", "acc_a");
    expect((await runWorkflow("p_check")).result).toEqual({ needsCheck: true });
    expect(sent.map((s) => JSON.parse(s.body))).toMatchObject([
      { type: "post.failed", post: { id: "p_fail", status: "failed", error: "Text too long", publishedAt: null } },
      { type: "post.needs_check", post: { id: "p_check", status: "needs_check", error: expect.stringMatching(/couldn't confirm/) } },
    ]);
  });

  it("a locked workspace (hosted mode) sends post.failed", async () => {
    await post("p_locked", "ws_a", "acc_a");
    expect((await runWorkflow("p_locked", { "sandbox check": { demo: false, locked: true } })).result).toEqual({ failed: true });
    expect(sent.map((s) => JSON.parse(s.body).type)).toEqual(["post.failed"]);
  });

  it("resolve with published: true sends post.published; resolving for a retry sends nothing", async () => {
    await post("p_res", "ws_a", "acc_a", { status: "needs_check" });
    const res = await call(owner, "/api/posts/p_res/resolve", { body: { published: true, url: "https://example.com/live" } });
    expect(res.status, res.text).toBe(200);
    expect(sent.map((s) => JSON.parse(s.body))).toMatchObject([{ id: "evt_p_res_1_published", type: "post.published", post: { id: "p_res", externalUrl: "https://example.com/live", error: null } }]);
    expect((await call(owner, "/api/posts/p_res/resolve", { body: { published: true } })).status).toBe(409);
    await post("p_res2", "ws_a", "acc_a", { status: "needs_check" });
    expect((await call(owner, "/api/posts/p_res2/resolve", { body: { published: false } })).status).toBe(200);
    expect(sent).toHaveLength(1);
    expect(await deliveries("p_res2")).toHaveLength(0);
  });

  it("stuck-post recovery records post.needs_check once; the next callback tick sends it", async () => {
    const old = Date.now() - 120 * MINUTE;
    statuses.set("wf_dead", "errored");
    await post("p_stuck", "ws_a", "acc_a", { status: "publishing", updatedAt: old, workflowId: "wf_dead" });
    await post("p_alive", "ws_a", "acc_a", { status: "publishing", updatedAt: old, workflowId: "wf_alive" });
    await post("p_stuck_none", "ws_none", "acc_none", { status: "publishing", updatedAt: old, workflowId: "wf_dead" });
    await recoverStuckPosts(E);
    await recoverStuckPosts(E);
    expect((await postRow("p_stuck")).status).toBe("needs_check");
    expect((await postRow("p_stuck_none")).status).toBe("needs_check");
    expect(sent).toHaveLength(0);
    await cron(TICK_CRON, Date.UTC(2026, 9, 13, 12, 10));
    expect(sent.map((s) => JSON.parse(s.body))).toMatchObject([{ type: "post.needs_check", post: { id: "p_stuck" } }]);
    expect(await deliveries("p_alive")).toHaveLength(0);
    expect(await deliveries("p_stuck_none")).toHaveLength(0);
    await run("DELETE FROM posts WHERE id = 'p_alive'");
  });

  it("no event when the guarded update did not happen", async () => {
    await post("p_race", "ws_a", "acc_a");
    vi.spyOn(hook, "publish").mockImplementation(async () => {
      await run("UPDATE posts SET status = 'cancelled', revision = revision + 1 WHERE id = 'p_race'");
      return { status: "published", externalId: "late" };
    });
    expect((await runWorkflow("p_race")).result).toEqual({ skipped: true });
    await post("p_race2", "ws_a", "acc_a");
    vi.spyOn(hook, "publish").mockImplementation(async () => {
      // Already failed by someone else at this revision.
      await run("UPDATE posts SET status = 'failed', updated_at = 5 WHERE id = 'p_race2'");
      throw new ProviderError("nope", "invalid");
    });
    await runWorkflow("p_race2");
    expect(await deliveries("p_race")).toHaveLength(0);
    expect(await deliveries("p_race2")).toHaveLength(0);
    expect(sent).toHaveLength(0);
  });

  it("instances replaying mark steps cached by older versions finish without a callback step", async () => {
    await post("p_old1", "ws_a", "acc_a");
    const failed = { load: Date.now(), claim: true, "sandbox check": false, publish: { ok: false, action: "fail", message: "no" } };
    expect(await runWorkflow("p_old1", { ...failed, "mark failed": null })).toMatchObject({ result: { failed: true } });
    const job = { kind: "failed", postId: "p_old1", workspaceId: "ws_a", accountName: "", provider: "webhook", text: "", devices: [{ id: "d", apns_token: "t", environment: "production" }] };
    const withPush = await runWorkflow("p_old1", { ...failed, "mark failed": job, notify: null });
    expect(withPush.names).toContain("notify"); // the push job they cached is still sent
    const published = { load: Date.now(), claim: true, "sandbox check": false, publish: { ok: true, value: { status: "published", externalId: "x" } } };
    for (const cached of [{ marked: true, push: null }, true, null]) {
      const { result, names } = await runWorkflow("p_old1", { ...published, "mark published": cached });
      expect(result).toMatchObject({ published: true });
      expect(names).not.toContain("status callbacks");
    }
    expect(withPush.names).not.toContain("status callbacks");
    expect(sent).toHaveLength(0);
  });

  it("only the workspace's own endpoints; none configured or demo: nothing recorded, no extra step or round trip", async () => {
    await post("p_other", "ws_b", "acc_b");
    await runWorkflow("p_other");
    await post("p_none", "ws_none", "acc_none");
    count.reset();
    const none = await runWorkflow("p_none");
    expect(count.calls, count.sql.join("\n")).toBe(12); // as in publish.test.ts
    expect(none.names).not.toContain("status callbacks");

    // Even with an endpoint row (none can be created there) a demo workspace sends nothing.
    await run("INSERT INTO status_callbacks (id, workspace_id, url, secret_enc, created_at, updated_at) VALUES ('scb_demo', 'ws_demo', 'https://receiver.example.com/demo', 'x', 1, 1)");
    await post("p_demo", "ws_demo", "acc_demo");
    await runWorkflow("p_demo");
    await post("p_demo2", "ws_demo", "acc_demo", { status: "needs_check" });
    expect((await call({ ...owner, ws: "ws_demo" }, "/api/posts/p_demo2/resolve", { body: { published: true } })).status).toBe(200);
    expect((await postRow("p_demo")).status).toBe("published");
    for (const id of ["p_other", "p_none", "p_demo", "p_demo2"]) expect(await deliveries(id), id).toHaveLength(0);
    expect(sent).toHaveLength(0);
  });
});

describe("delivery", () => {
  it("retries network errors, 429 and 5xx with the same event id and body; the post is untouched", async () => {
    await post("p_retry", "ws_a", "acc_a");
    answers.set(URL_A, () => new Response("secret internals", { status: 503 }));
    expect((await runWorkflow("p_retry")).result).toMatchObject({ published: true });
    const before = await postRow("p_retry");
    expect(before.status).toBe("published");
    let [d] = await deliveries("p_retry");
    expect(d).toMatchObject({ status: "pending", attempts: 1, response_status: 503, error: "HTTP 503" });
    expect(JSON.stringify(d)).not.toContain("internals");
    expect(d.next_attempt_at - Date.now()).toBeGreaterThan(RETRY_DELAYS[0] - 10_000);

    // Not due yet.
    await retryStatusCallbacks(E);
    expect(sent).toHaveLength(1);

    await makeDue("p_retry");
    answers.set(URL_A, () => new Response(null, { status: 429 }));
    await retryStatusCallbacks(E);
    await makeDue("p_retry");
    answers.set(URL_A, () => Promise.reject(new TypeError("Network connection lost to 10.0.0.1")));
    await retryStatusCallbacks(E);
    [d] = await deliveries("p_retry");
    expect(d).toMatchObject({ status: "pending", attempts: 3, response_status: null, error: "Network error" });
    await makeDue("p_retry");
    answers.delete(URL_A);
    await retryStatusCallbacks(E);
    expect((await deliveries("p_retry"))[0]).toMatchObject({ status: "delivered", attempts: 4, response_status: 204, error: null });
    expect(sent).toHaveLength(4);
    expect(new Set(sent.map((s) => s.headers["x-postflare-event-id"])).size).toBe(1);
    expect(new Set(sent.map((s) => s.body)).size).toBe(1);
    expect(await postRow("p_retry")).toEqual(before);
  });

  it("a permanently failing endpoint is given up on, without touching the post or publishing again", async () => {
    await post("p_dead", "ws_a", "acc_a");
    answers.set(URL_A, () => new Response(null, { status: 500 }));
    await runWorkflow("p_dead");
    const before = await postRow("p_dead");
    for (let i = 0; i < MAX_ATTEMPTS + 3; i++) {
      await makeDue("p_dead");
      await retryStatusCallbacks(E);
    }
    expect(sent).toHaveLength(MAX_ATTEMPTS);
    expect((await deliveries("p_dead"))[0]).toMatchObject({ status: "failed", attempts: MAX_ATTEMPTS, error: "HTTP 500" });
    expect(await postRow("p_dead")).toEqual(before);
    expect(hook.publish).toHaveBeenCalledTimes(1);
  });

  it("other answers are final: 4xx, and redirects (not followed)", async () => {
    for (const [id, status, error] of [["p_410", 410, "HTTP 410"], ["p_302", 302, "HTTP 302 (redirects are not followed)"]] as const) {
      answers.set(URL_A, () => new Response(null, { status, headers: { location: "https://elsewhere.example.com/" } }));
      await post(id, "ws_a", "acc_a");
      await runWorkflow(id);
      expect((await deliveries(id))[0]).toMatchObject({ status: "failed", attempts: 1, response_status: status, error });
    }
    expect(sent.map((s) => s.url)).toEqual([URL_A, URL_A]);
  });

  it("a D1 failure while delivering does not fail the workflow", async () => {
    await post("p_d1", "ws_a", "acc_a");
    const prepare = DB.prepare.bind(DB);
    const broken = new Proxy(DB, {
      get: (target, prop) =>
        prop === "prepare"
          ? (sql: string) => {
              if (sql.includes("UPDATE status_callback_deliveries")) throw new Error("D1 is down");
              return prepare(sql);
            }
          : Reflect.get(target, prop, target),
    });
    const real = E.DB;
    vi.spyOn(console, "error").mockImplementation(() => {});
    E.DB = broken;
    try {
      expect((await runWorkflow("p_d1")).result).toMatchObject({ published: true });
    } finally {
      E.DB = real;
    }
    expect(sent).toHaveLength(0);
    // Recorded with the status change, so the cron sends it.
    await retryStatusCallbacks(E);
    expect(sent).toHaveLength(1);
  });

  it("overlapping deliverers send each delivery once; an attempt cut short is sent again with the same id", async () => {
    await run(
      `INSERT INTO status_callback_deliveries (id, callback_id, workspace_id, event_id, type, post_id, payload, next_attempt_at, created_at)
       SELECT 'scd_' || value, ?, 'ws_a', 'evt_' || value, 'post.published', 'p_many', '{}', 0, 1 FROM json_each('[1,2,3,4,5,6,7,8]')`,
      a.id,
    );
    count.reset();
    await Promise.all([retryStatusCallbacks(E), retryStatusCallbacks(E)]);
    expect(sent).toHaveLength(8);
    expect(count.queries + count.batchStatements, count.sql.join("\n")).toBeLessThanOrEqual(6);
    // Sent, but the isolate died before storing it: the lease keeps it away from others, then it is due again.
    await run("UPDATE status_callback_deliveries SET status = 'pending', attempts = 1, next_attempt_at = ? WHERE id = 'scd_1'", Date.now() + 4 * MINUTE);
    await retryStatusCallbacks(E);
    expect(sent).toHaveLength(8);
    await run("UPDATE status_callback_deliveries SET next_attempt_at = 0 WHERE id = 'scd_1'");
    await retryStatusCallbacks(E);
    expect(sent).toHaveLength(9);
    expect(sent[8].headers["x-postflare-event-id"]).toBe("evt_1");
  });

  it("retries run on the cron ticks no job uses; with one trigger per job, on the publishing one", async () => {
    const at = (h: number, m: number) => Date.UTC(2026, 9, 13, h, m);
    expect([0, 5, 10, 15, 20, 25, 40, 55].map((m) => callbackTick(TICK_CRON, at(12, m)))).toEqual([false, false, true, false, false, true, true, true]);
    expect(callbackTick(TICK_CRON, at(3, 10))).toBe(false); // the daily job
    expect([FREQUENT_CRON, METRICS_CRON, DAILY_CRON].map((c) => callbackTick(c, at(12, 0)))).toEqual([true, false, false]);
    // Nothing due: one query.
    count.reset();
    await cron(TICK_CRON, at(12, 25));
    expect(count.calls, count.sql.join("\n")).toBe(1);
  });

  it("the daily job deletes deliveries after 30 days and settles interrupted last attempts", async () => {
    const t = Date.now();
    const add = (id: string, createdAt: number, attempts: number) =>
      run(
        "INSERT INTO status_callback_deliveries (id, callback_id, workspace_id, event_id, type, payload, attempts, next_attempt_at, created_at) VALUES (?1, ?2, 'ws_a', ?1, 'post.failed', '{}', ?3, 1, ?4)",
        id,
        a.id,
        attempts,
        createdAt,
      );
    await add("scd_old", t - 31 * 24 * 60 * MINUTE, 1);
    await add("scd_cut", t, MAX_ATTEMPTS);
    await cron(DAILY_CRON, t);
    expect(await one("SELECT id FROM status_callback_deliveries WHERE id = 'scd_old'")).toBeNull();
    expect((await one("SELECT status FROM status_callback_deliveries WHERE id = 'scd_cut'")).status).toBe("failed");
  });
});

describe("settings API", () => {
  it("creates, lists, changes, tests and deletes; the secret is returned once and stored encrypted", async () => {
    const b = await endpoint(owner, `${URL_B}#frag`);
    expect(b).toMatchObject({ url: URL_B, enabled: true, secret: expect.stringMatching(/^pfcs_.{40,}$/) });
    const stored = await one("SELECT * FROM status_callbacks WHERE id = ?", b.id);
    expect(JSON.stringify(stored)).not.toContain(b.secret);
    const list = await call(owner, "/api/status-callbacks");
    expect(list.json.map((x: any) => x.id)).toEqual([a.id, b.id]);
    expect(list.text).not.toContain("secret");

    // Both endpoints get the same event.
    await post("p_two", "ws_a", "acc_a");
    await runWorkflow("p_two");
    expect(sent.map((s) => s.url).sort()).toEqual([URL_A, URL_B]);
    expect(new Set(sent.map((s) => s.headers["x-postflare-event-id"]))).toEqual(new Set(["evt_p_two_0_published"]));

    // Test event: sent now, never retried.
    sent = [];
    answers.set(URL_B, () => new Response("private detail", { status: 500 }));
    const failed = await call(owner, `/api/status-callbacks/${b.id}/test`, { method: "POST" });
    expect(failed.status, failed.text).toBe(200);
    expect(failed.json).toMatchObject({ type: "callback.test", postId: null, status: "failed", attempts: 1, nextAttemptAt: null, responseStatus: 500, error: "HTTP 500" });
    expect(failed.text).not.toContain("private detail");
    answers.delete(URL_B);
    const ok = await call(owner, `/api/status-callbacks/${b.id}/test`, { method: "POST" });
    expect(ok.json).toMatchObject({ status: "delivered", responseStatus: 204 });
    expect(JSON.parse(sent[1].body)).toMatchObject({ type: "callback.test", post: null });
    expect(sent[1].headers["x-postflare-signature"]).toBe(await signStatusCallback(b.secret, Number(sent[1].headers["x-postflare-timestamp"]), sent[1].body));

    const recent = await call(owner, `/api/status-callbacks/${b.id}/deliveries`);
    expect(recent.json.map((d: any) => d.type).sort()).toEqual(["callback.test", "callback.test", "post.published"]);
    expect((await call(owner, `/api/status-callbacks/${b.id}/deliveries?limit=1`)).json).toHaveLength(1);

    // A failing delivery follows a corrected URL, and is dropped when the endpoint is turned off.
    answers.set(URL_B, () => new Response(null, { status: 500 }));
    await post("p_moved", "ws_a", "acc_a");
    await runWorkflow("p_moved");
    const moved = "https://receiver.example.com/moved";
    expect((await call(owner, `/api/status-callbacks/${b.id}`, { method: "PATCH", body: { url: moved } })).json).toMatchObject({ url: moved, enabled: true });
    answers.set(moved, () => new Response(null, { status: 500 }));
    await makeDue("p_moved");
    sent = [];
    await retryStatusCallbacks(E);
    expect(sent.map((s) => s.url)).toEqual([moved]);
    expect((await call(owner, `/api/status-callbacks/${b.id}`, { method: "PATCH", body: { enabled: false } })).json).toMatchObject({ enabled: false });
    expect(await one("SELECT status, error FROM status_callback_deliveries WHERE post_id = 'p_moved' AND callback_id = ?", b.id)).toEqual({ status: "failed", error: "The endpoint was turned off" });
    await post("p_off", "ws_a", "acc_a");
    await runWorkflow("p_off");
    expect((await deliveries("p_off")).map((d) => d.callback_id)).toEqual([a.id]);

    expect((await call(owner, `/api/status-callbacks/${b.id}`, { method: "DELETE" })).status).toBe(200);
    expect((await one("SELECT COUNT(*) AS n FROM status_callback_deliveries WHERE callback_id = ?", b.id)).n).toBe(0);
    const log = await all("SELECT action, data FROM audit_log WHERE action LIKE 'status_callback.%'");
    expect(new Set(log.map((l) => l.action))).toEqual(new Set(["status_callback.create", "status_callback.update", "status_callback.delete"]));
  });

  it("validates the URL and caps the endpoints of a workspace", async () => {
    for (const url of ["http://receiver.example.com/", "ftp://x.example.com", "nope", "https://u:p@receiver.example.com/", "", null]) {
      expect((await call(owner, "/api/status-callbacks", { body: { url } })).status, String(url)).toBe(400);
      expect((await call(owner, `/api/status-callbacks/${a.id}`, { method: "PATCH", body: { url } })).status, String(url)).toBe(400);
    }
    expect((await call(owner, `/api/status-callbacks/${a.id}`, { method: "PATCH", body: {} })).status).toBe(400);
    const made = [];
    for (let i = 0; i < 4; i++) made.push(await endpoint(owner, `https://receiver.example.com/cap${i}`));
    expect((await call(owner, "/api/status-callbacks", { body: { url: "https://receiver.example.com/cap5" } })).status).toBe(409);
    for (const m of made) await call(owner, `/api/status-callbacks/${m.id}`, { method: "DELETE" });
  });

  it("refuses API keys, device tokens, members without workspace.manage, visitors, other workspaces and the demo", async () => {
    const key = await call(owner, "/api/keys", { body: { name: "k" } });
    expect(key.status, key.text).toBe(201);
    const device = await call(null, "/api/auth/device", { body: { email: "owner@example.com", password: PW, deviceName: "phone" }, headers: { "cf-connecting-ip": "10.8.0.9" } });
    expect(device.status, device.text).toBe(200);
    const cases: Array<[string, Client | null, number]> = [
      ["api key", { key: key.json.token }, 403],
      ["device", { key: device.json.token, ws: "ws_a" }, 403],
      ["editor", editor, 403],
      ["visitor", null, 401],
      ["other workspace", { ...other, ws: "ws_a" }, 404],
      ["demo workspace", { ...owner, ws: "ws_demo" }, 403],
    ];
    const requests: Array<[string, string, unknown?]> = [
      ["GET", ""],
      ["POST", "", { url: URL_B }],
      ["PATCH", `/${a.id}`, { url: URL_B }],
      ["DELETE", `/${a.id}`],
      ["POST", `/${a.id}/test`],
      ["GET", `/${a.id}/deliveries`],
    ];
    for (const [who, client, status] of cases) {
      for (const [method, path, body] of requests) {
        expect((await call(client, `/api/status-callbacks${path}`, { method, body })).status, `${who} ${method} ${path}`).toBe(status);
      }
    }
    // Signed in to their own workspace, with the id of an endpoint of this one.
    for (const [method, path, body] of requests.slice(2)) {
      expect((await call(other, `/api/status-callbacks${path}`, { method, body })).status, `${method} ${path}`).toBe(404);
    }
    expect((await call(other, "/api/status-callbacks")).json).toEqual([]);
    expect((await one("SELECT url FROM status_callbacks WHERE id = ?", a.id)).url).toBe(URL_A);
    expect(sent).toHaveLength(0);
  });

  it("removing an account or a workspace removes its deliveries (and endpoints)", async () => {
    const gone = { ...owner, ws: "ws_gone" };
    await endpoint(gone, "https://receiver.example.com/gone");
    await account("acc_gone2", "ws_gone");
    await post("p_gone1", "ws_gone", "acc_gone");
    await post("p_gone2", "ws_gone", "acc_gone2");
    await runWorkflow("p_gone1");
    await runWorkflow("p_gone2");
    await removeAccounts(E, ["acc_gone2"]);
    expect(await deliveries("p_gone2")).toHaveLength(0);
    expect(await deliveries("p_gone1")).toHaveLength(1);
    await deleteWorkspace(E, "ws_gone");
    expect(await deliveries("p_gone1")).toHaveLength(0);
    expect((await one("SELECT COUNT(*) AS n FROM status_callbacks WHERE workspace_id = 'ws_gone'")).n).toBe(0);
  });
});

describe("migration", () => {
  it("applies when an earlier numbered migration only arrives after it", async () => {
    // A fresh database: this file uses STATUS_CALLBACKS_DB for everything else.
    const db = env.MFA_DB;
    const names = async () => (await db.prepare("SELECT name FROM d1_migrations ORDER BY id").all<{ name: string }>()).results.map((r) => r.name);
    await migrate(db, (n) => !n.startsWith("0024"));
    expect((await names()).at(-1)).toBe("0026_status_callbacks.sql");
    await migrate(db);
    expect((await names()).at(-1)).toBe("0024_security.sql");
  });
});

// worker/callbacks.ts: code run on publish, here the D1 HTTP API request for stoic-quotes.
describe("onPublished callback", () => {
  const D1_URL = "https://api.cloudflare.com/client/v4/accounts/acct/d1/database/quotes/query";
  const calls = () => sent.filter((s) => s.url === D1_URL);
  beforeEach(() => void Object.assign(E, { QUOTES_API_TOKEN: "tok", QUOTES_ACCOUNT_ID: "acct", QUOTES_DATABASE_ID: "quotes" }));
  afterEach(() => {
    delete E.QUOTES_API_TOKEN;
  });

  it("posts the posted_at update to the D1 API", async () => {
    await post("cb_ok", "ws_none", "acc_none");
    expect((await runWorkflow("cb_ok")).result).toMatchObject({ published: true });
    expect(calls()).toHaveLength(1);
    expect(calls()[0].headers.authorization).toBe("Bearer tok");
    const body = JSON.parse(calls()[0].body);
    expect(body.sql).toBe("UPDATE quotes SET posted_at = datetime('now') WHERE postflare_id = ? AND posted_at IS NULL");
    expect(body.params).toEqual(["cb_ok"]);
  });

  it("is not called for a failed post, and sends nothing without a token", async () => {
    await post("cb_none", "ws_none", "acc_none");
    delete E.QUOTES_API_TOKEN;
    await runWorkflow("cb_none");
    E.QUOTES_API_TOKEN = "tok";
    await post("cb_fail", "ws_none", "acc_none");
    vi.spyOn(hook, "publish").mockRejectedValue(new ProviderError("Too long", "invalid"));
    expect((await runWorkflow("cb_fail")).result).toMatchObject({ failed: true });
    expect(calls()).toHaveLength(0);
  });

  it("a failing callback never affects the post", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    answers.set(D1_URL, () => new Response(null, { status: 500 }));
    await post("cb_down", "ws_none", "acc_none");
    expect((await runWorkflow("cb_down")).result).toMatchObject({ published: true });
    expect(await postRow("cb_down")).toMatchObject({ status: "published", external_id: "x1" });
  });

  it("runs when a post is marked as published by hand", async () => {
    await post("cb_res", "ws_a", "acc_a", { status: "needs_check" });
    expect((await call(owner, "/api/posts/cb_res/resolve", { body: { published: true } })).status).toBe(200);
    expect(JSON.parse(calls()[0].body).params).toEqual(["cb_res"]);
  });
});
