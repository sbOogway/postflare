// Status callbacks: a signed POST to the workspace's own https endpoints when a post is published, fails or needs a
// check (docs/api.md "Status callbacks"). Not the "Webhook" platform (providers/webhook.ts), which is a publishing
// destination.
//
// An event is recorded as one `status_callback_deliveries` row per endpoint, in the same D1 batch as the guarded
// status change (`statusCallbackStatement`), and delivered from there: right away by whoever changed the status, then
// by the cron (`retryStatusCallbacks`) until it is accepted or the attempts run out. Delivery only ever writes to its
// own table, so it cannot touch the post.
//
// Free plan budget: with no endpoint, one more statement in the status change's batch (an index lookup) and one query
// per idle cron tick. A delivery run is 3 queries (claim, endpoints, results) and at most RETRIES_PER_TICK fetches.
import type { PostStatus, StatusCallbackEventType } from "../../shared/types";
import { decryptJson } from "./crypto";
import { newId, now } from "./util";

export const MAX_CALLBACKS_PER_WORKSPACE = 5;
export const CALLBACK_TIMEOUT_MS = 10_000;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
/** Pause after the 1st, 2nd... failed attempt; no pause left = the delivery failed for good. ~47 hours in all. */
export const RETRY_DELAYS = [5 * MINUTE, 15 * MINUTE, 30 * MINUTE, HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR, 24 * HOUR];
export const MAX_ATTEMPTS = RETRY_DELAYS.length + 1;
export const RETRIES_PER_TICK = 30;
/** Workers keep at most 6 connections open per invocation; a queued fetch would eat into its timeout. */
const CONCURRENCY = 5;
/** Longer than a full run (30 deliveries, 5 at a time, 10 s each): an attempt cut short is due again after it. */
const LEASE = 5 * MINUTE;
const RETENTION = 30 * 24 * HOUR;

type CallbackStatus = Extract<PostStatus, "published" | "failed" | "needs_check">;

/**
 * Records the event of a status change, for the batch that makes it (after the UPDATE). Guarded like the post log and
 * usage event of that batch: only when the post is at `revision`, in `status`, with `updated_at = t`. A post enters
 * each of these statuses at most once per revision, so the event id is derived from them and a second insert is
 * ignored. Returns the new delivery ids (`deliveryIds`). Nothing in demo workspaces.
 */
export function statusCallbackStatement(db: D1Database, postId: string, revision: number, status: CallbackStatus, t: number): D1PreparedStatement {
  const eventId = `evt_${postId}_${revision}_${status}`;
  const type: StatusCallbackEventType = `post.${status}`;
  return db
    .prepare(
      `INSERT OR IGNORE INTO status_callback_deliveries (id, callback_id, workspace_id, event_id, type, post_id, payload, next_attempt_at, created_at)
       SELECT 'scd_' || lower(hex(randomblob(12))), s.id, s.workspace_id, ?1, ?2, p.id,
              json_object('id', ?1, 'type', ?2, 'createdAt', p.updated_at, 'post', json_object(
                'id', p.id, 'accountId', p.account_id, 'status', p.status, 'scheduledAt', p.scheduled_at, 'publishedAt', p.published_at,
                'externalId', p.external_id, 'externalUrl', p.external_url, 'error', p.error)),
              p.updated_at, p.updated_at
       FROM posts p JOIN workspaces w ON w.id = p.workspace_id AND w.is_demo = 0
       JOIN status_callbacks s ON s.workspace_id = p.workspace_id AND s.enabled = 1
       WHERE p.id = ?3 AND p.revision = ?4 AND p.status = ?5 AND p.updated_at = ?6
       RETURNING id`,
    )
    .bind(eventId, type, postId, revision, status, t);
}

/** The delivery ids recorded by `statusCallbackStatement`, from its batch result. */
export const deliveryIds = (result: D1Result | undefined): string[] => ((result?.results ?? []) as Array<{ id: string }>).map((r) => r.id);

// ---------- Sending ----------

/** `v1=` + hex HMAC-SHA256 of `<timestamp>.<body>`, keyed with the UTF-8 bytes of the endpoint's secret. */
export async function signStatusCallback(secret: string, timestamp: number, body: string): Promise<string> {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey("raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, enc.encode(`${timestamp}.${body}`)));
  return `v1=${[...sig].map((b) => b.toString(16).padStart(2, "0")).join("")}`;
}

interface Attempt {
  ok: boolean;
  retry: boolean;
  responseStatus: number | null;
  error: string | null;
}

/** One request. Never throws, never follows a redirect, never reads the response body (nor keeps anything of it). */
async function send(url: string, secret: string, event: { id: string; type: string; payload: string }): Promise<Attempt> {
  try {
    const timestamp = Math.floor(Date.now() / 1000);
    const res = await fetch(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "user-agent": "Postflare-Status-Callbacks/1",
        "x-postflare-event": event.type,
        "x-postflare-event-id": event.id,
        "x-postflare-timestamp": String(timestamp),
        "x-postflare-signature": await signStatusCallback(secret, timestamp, event.payload),
      },
      body: event.payload,
      redirect: "manual",
      signal: AbortSignal.timeout(CALLBACK_TIMEOUT_MS),
    });
    await res.body?.cancel().catch(() => {});
    const redirect = res.status >= 300 && res.status < 400;
    return {
      ok: res.ok,
      retry: res.status === 429 || res.status >= 500,
      responseStatus: res.status,
      error: res.ok ? null : `HTTP ${res.status}${redirect ? " (redirects are not followed)" : ""}`,
    };
  } catch (err) {
    const timeout = (err as Error)?.name === "TimeoutError" || (err as Error)?.name === "AbortError";
    return { ok: false, retry: true, responseStatus: null, error: timeout ? `No response within ${CALLBACK_TIMEOUT_MS / 1000} seconds` : "Network error" };
  }
}

interface ClaimedRow {
  id: string;
  callback_id: string;
  event_id: string;
  type: string;
  payload: string;
  attempts: number;
}

/**
 * Sends deliveries that are due: `ids` (just recorded), or whatever the cron finds. Claiming is one UPDATE that counts
 * the attempt and moves `next_attempt_at` past the lease, so overlapping runs never take the same row; a run that dies
 * leaves it due again (hence "at least once").
 */
async function deliver(env: Env, dueBy: number, ids: string[] | null): Promise<void> {
  const db = env.DB;
  const { results: rows } = await db
    .prepare(
      `UPDATE status_callback_deliveries SET attempts = attempts + 1, next_attempt_at = ?1 WHERE id IN (
         SELECT id FROM status_callback_deliveries WHERE status = 'pending' AND next_attempt_at <= ?2 AND attempts < ${MAX_ATTEMPTS}
           ${ids ? "AND id IN (SELECT value FROM json_each(?3))" : ""} ORDER BY next_attempt_at LIMIT ${RETRIES_PER_TICK})
       RETURNING id, callback_id, event_id, type, payload, attempts`,
    )
    .bind(now() + LEASE, dueBy, ...(ids ? [JSON.stringify(ids)] : []))
    .all<ClaimedRow>();
  if (!rows.length) return;

  // The URL and secret as they are now: fixing a wrong URL also fixes the deliveries that are waiting.
  const { results: endpoints } = await db
    .prepare("SELECT id, url, secret_enc FROM status_callbacks WHERE enabled = 1 AND id IN (SELECT value FROM json_each(?))")
    .bind(JSON.stringify([...new Set(rows.map((r) => r.callback_id))]))
    .all<{ id: string; url: string; secret_enc: string }>();
  const targets = new Map(
    await Promise.all(endpoints.map(async (e) => [e.id, { url: e.url, secret: await decryptJson<string>(env, e.secret_enc).catch(() => null) }] as const)),
  );

  const done: unknown[] = [];
  const queue = [...rows];
  const work = async () => {
    for (let row = queue.shift(); row; row = queue.shift()) {
      const target = targets.get(row.callback_id);
      const a: Attempt = !target
        ? { ok: false, retry: false, responseStatus: null, error: "The endpoint was turned off" }
        : target.secret === null
          ? { ok: false, retry: true, responseStatus: null, error: "The signing secret could not be decrypted" }
          : await send(target.url, target.secret, { id: row.event_id, type: row.type, payload: row.payload });
      const t = now();
      const delay = a.retry ? RETRY_DELAYS[row.attempts - 1] : undefined;
      done.push({
        id: row.id,
        attempts: row.attempts,
        status: a.ok ? "delivered" : delay === undefined ? "failed" : "pending",
        next: t + (delay ?? 0),
        response: a.responseStatus,
        error: a.error,
        delivered: a.ok ? t : null,
      });
    }
  };
  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, rows.length) }, work));

  // `attempts`: a run that outlived its lease must not overwrite a newer attempt, unless it got through.
  await db
    .prepare(
      `UPDATE status_callback_deliveries AS d SET status = json_extract(j.value, '$.status'), next_attempt_at = json_extract(j.value, '$.next'),
         response_status = json_extract(j.value, '$.response'), error = json_extract(j.value, '$.error'), delivered_at = json_extract(j.value, '$.delivered')
       FROM json_each(?) AS j
       WHERE d.id = json_extract(j.value, '$.id') AND d.status = 'pending'
         AND (d.attempts = json_extract(j.value, '$.attempts') OR json_extract(j.value, '$.status') = 'delivered')`,
    )
    .bind(JSON.stringify(done))
    .run();
}

/** First attempt of deliveries just recorded. Never throws: what is not sent now is left to the cron. */
export async function deliverStatusCallbacks(env: Env, ids: string[]): Promise<void> {
  if (!ids.length) return;
  await deliver(env, now(), ids).catch((err) => console.error("status callbacks not delivered", err));
}

/** Cron: due retries, and events whose first attempt never ran. A minute early, so a retry doesn't just miss its tick. */
export async function retryStatusCallbacks(env: Env): Promise<void> {
  await deliver(env, now() + MINUTE, null).catch((err) => console.error("status callback retries failed", err));
}

/** Daily cron: old deliveries, and those whose last attempt was cut short (no attempt left to settle them). */
export function pruneStatusCallbackStatements(db: D1Database, t: number): D1PreparedStatement[] {
  return [
    db.prepare("DELETE FROM status_callback_deliveries WHERE created_at < ?").bind(t - RETENTION),
    db
      .prepare(`UPDATE status_callback_deliveries SET status = 'failed', error = 'The last attempt was interrupted' WHERE status = 'pending' AND attempts >= ${MAX_ATTEMPTS} AND next_attempt_at < ?`)
      .bind(t),
  ];
}

/** Sends a signed `callback.test` event now (one attempt, never retried) and records it. Returns the delivery's id. */
export async function sendTestCallback(env: Env, endpoint: { id: string; workspace_id: string; url: string; secret_enc: string }): Promise<string> {
  const t = now();
  const id = newId("scd_");
  const event = { id: newId("evt_test_"), type: "callback.test" satisfies StatusCallbackEventType };
  const payload = JSON.stringify({ ...event, createdAt: t, post: null });
  const a = await send(endpoint.url, await decryptJson<string>(env, endpoint.secret_enc), { ...event, payload });
  await env.DB.prepare(
    `INSERT INTO status_callback_deliveries (id, callback_id, workspace_id, event_id, type, payload, status, attempts, next_attempt_at, response_status, error, created_at, delivered_at)
     SELECT ?, id, workspace_id, ?, ?, ?, ?, 1, ?, ?, ?, ?, ? FROM status_callbacks WHERE id = ? AND workspace_id = ?`,
  )
    .bind(id, event.id, event.type, payload, a.ok ? "delivered" : "failed", t, a.responseStatus, a.error, t, a.ok ? now() : null, endpoint.id, endpoint.workspace_id)
    .run();
  return id;
}

/** A usable endpoint URL (without its fragment), or why it is not one. */
export function callbackUrl(input: unknown): { url: string } | { error: string } {
  let u: URL;
  try {
    u = new URL(String(input ?? "").trim());
  } catch {
    return { error: "Enter a valid url" };
  }
  if (u.protocol !== "https:") return { error: "The url must use https" };
  if (u.username || u.password) return { error: "The url cannot contain credentials" };
  u.hash = "";
  const url = u.toString();
  return url.length > 2000 ? { error: "The url is too long" } : { url };
}
