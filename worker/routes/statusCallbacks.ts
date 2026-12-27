import { Hono, type Context } from "hono";
import type { CreatedStatusCallbackDTO, StatusCallbackDTO, StatusCallbackDeliveryDTO } from "../../shared/types";
import { audit } from "../lib/audit";
import { forbidDemoUser, forbidInDemoWorkspace, requirePermission, wsId, type AppEnv } from "../lib/auth";
import { encryptJson } from "../lib/crypto";
import { MAX_CALLBACKS_PER_WORKSPACE, callbackUrl, sendTestCallback } from "../lib/status-callbacks";
import { newId, now, randomToken } from "../lib/util";

/** Settings of the workspace's status callbacks (lib/status-callbacks.ts, docs/api.md "Status callbacks"). */
export const statusCallbackRoutes = new Hono<AppEnv>();

statusCallbackRoutes.use(
  "/status-callbacks/*",
  requirePermission("workspace.manage"),
  async (c, next) => {
    // Like API keys: a leaked key must not be able to send the workspace's events somewhere that outlives it.
    if (c.var.auth !== "session") return c.json({ error: "Status callbacks can only be managed by a signed-in person, not with an API key or a device token", code: "session_required" }, 403);
    return next();
  },
  forbidDemoUser,
  forbidInDemoWorkspace("Status callbacks"),
);

interface CallbackRow {
  id: string;
  workspace_id: string;
  url: string;
  secret_enc: string;
  enabled: number;
  created_at: number;
  updated_at: number;
}

const toDto = (r: CallbackRow): StatusCallbackDTO => ({ id: r.id, url: r.url, enabled: !!r.enabled, createdAt: r.created_at, updatedAt: r.updated_at });

const findCallback = (c: Context<AppEnv>, id: string) =>
  c.env.DB.prepare("SELECT * FROM status_callbacks WHERE id = ? AND workspace_id = ?").bind(id, wsId(c)).first<CallbackRow>();

const DELIVERY_COLUMNS = `id, event_id AS eventId, type, post_id AS postId, status, attempts, CASE WHEN status = 'pending' THEN next_attempt_at END AS nextAttemptAt,
  response_status AS responseStatus, error, created_at AS createdAt, delivered_at AS deliveredAt`;

statusCallbackRoutes.get("/status-callbacks", async (c) => {
  const { results } = await c.env.DB.prepare("SELECT * FROM status_callbacks WHERE workspace_id = ? ORDER BY created_at, id").bind(wsId(c)).all<CallbackRow>();
  return c.json(results.map(toDto));
});

statusCallbackRoutes.post("/status-callbacks", async (c) => {
  const body = await c.req.json<{ url?: unknown; enabled?: unknown }>().catch(() => null);
  const target = callbackUrl(body?.url);
  if ("error" in target) return c.json({ error: target.error }, 400);
  if (body?.enabled !== undefined && typeof body.enabled !== "boolean") return c.json({ error: "enabled must be a boolean" }, 400);
  const t = now();
  const secret = `pfcs_${randomToken(32)}`;
  const row: CallbackRow = {
    id: newId("scb_"),
    workspace_id: wsId(c),
    url: target.url,
    secret_enc: await encryptJson(c.env, secret),
    enabled: body?.enabled === false ? 0 : 1,
    created_at: t,
    updated_at: t,
  };
  const res = await c.env.DB.prepare(
    `INSERT INTO status_callbacks (id, workspace_id, url, secret_enc, enabled, created_by, created_at, updated_at)
     SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7 WHERE (SELECT COUNT(*) FROM status_callbacks WHERE workspace_id = ?2) < ${MAX_CALLBACKS_PER_WORKSPACE}`,
  )
    .bind(row.id, row.workspace_id, row.url, row.secret_enc, row.enabled, c.var.user.id, t)
    .run();
  if (!res.meta.changes) return c.json({ error: `A workspace can have at most ${MAX_CALLBACKS_PER_WORKSPACE} status callbacks` }, 409);
  await audit(c, "status_callback.create", c.var.user.id, { callbackId: row.id, host: new URL(row.url).host, workspaceId: row.workspace_id });
  return c.json({ ...toDto(row), secret } satisfies CreatedStatusCallbackDTO, 201);
});

statusCallbackRoutes.patch("/status-callbacks/:id", async (c) => {
  const row = await findCallback(c, c.req.param("id"));
  if (!row) return c.json({ error: "Not found" }, 404);
  const body = await c.req.json<{ url?: unknown; enabled?: unknown }>().catch(() => null);
  if (!body || (body.url === undefined && body.enabled === undefined)) return c.json({ error: "url or enabled is required" }, 400);
  if (body.enabled !== undefined && typeof body.enabled !== "boolean") return c.json({ error: "enabled must be a boolean" }, 400);
  let url = row.url;
  if (body.url !== undefined) {
    const target = callbackUrl(body.url);
    if ("error" in target) return c.json({ error: target.error }, 400);
    url = target.url;
  }
  const next: CallbackRow = { ...row, url, enabled: body.enabled === undefined ? row.enabled : body.enabled ? 1 : 0, updated_at: now() };
  const db = c.env.DB;
  const [res] = await db.batch([
    db.prepare("UPDATE status_callbacks SET url = ?, enabled = ?, updated_at = ? WHERE id = ? AND workspace_id = ?").bind(next.url, next.enabled, next.updated_at, row.id, wsId(c)),
    // Turned off: what is still waiting is dropped, not sent if it is turned on again later.
    ...(next.enabled
      ? []
      : [
          db
            .prepare("UPDATE status_callback_deliveries SET status = 'failed', error = 'The endpoint was turned off' WHERE callback_id = ? AND workspace_id = ? AND status = 'pending'")
            .bind(row.id, wsId(c)),
        ]),
  ]);
  if (!res.meta.changes) return c.json({ error: "Not found" }, 404);
  await audit(c, "status_callback.update", c.var.user.id, { callbackId: row.id, host: new URL(next.url).host, enabled: !!next.enabled, workspaceId: wsId(c) });
  return c.json(toDto(next));
});

statusCallbackRoutes.delete("/status-callbacks/:id", async (c) => {
  // Its deliveries go with it (ON DELETE CASCADE).
  const res = await c.env.DB.prepare("DELETE FROM status_callbacks WHERE id = ? AND workspace_id = ?").bind(c.req.param("id"), wsId(c)).run();
  if (!res.meta.changes) return c.json({ error: "Not found" }, 404);
  await audit(c, "status_callback.delete", c.var.user.id, { callbackId: c.req.param("id"), workspaceId: wsId(c) });
  return c.json({ ok: true });
});

/** Sends a `callback.test` event now and answers with its outcome (200 even when the endpoint refused it). */
statusCallbackRoutes.post("/status-callbacks/:id/test", async (c) => {
  const row = await findCallback(c, c.req.param("id"));
  if (!row) return c.json({ error: "Not found" }, 404);
  const id = await sendTestCallback(c.env, row);
  const delivery = await c.env.DB.prepare(`SELECT ${DELIVERY_COLUMNS} FROM status_callback_deliveries WHERE id = ? AND workspace_id = ?`).bind(id, wsId(c)).first<StatusCallbackDeliveryDTO>();
  return delivery ? c.json(delivery) : c.json({ error: "Not found" }, 404);
});

statusCallbackRoutes.get("/status-callbacks/:id/deliveries", async (c) => {
  const row = await findCallback(c, c.req.param("id"));
  if (!row) return c.json({ error: "Not found" }, 404);
  const limit = Math.min(Math.max(Math.trunc(Number(c.req.query("limit"))) || 50, 1), 100);
  const { results } = await c.env.DB.prepare(
    `SELECT ${DELIVERY_COLUMNS} FROM status_callback_deliveries WHERE callback_id = ? AND workspace_id = ? ORDER BY created_at DESC, id LIMIT ?`,
  )
    .bind(row.id, wsId(c), limit)
    .all<StatusCallbackDeliveryDTO>();
  return c.json(results);
});
