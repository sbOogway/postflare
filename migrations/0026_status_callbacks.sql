-- Status callbacks: signed POSTs to https endpoints of a workspace when a post is published, fails or needs a check
-- (worker/lib/status-callbacks.ts, docs/api.md "Status callbacks"). Not the "Webhook" platform, which publishes the
-- content of a post to a URL.
CREATE TABLE status_callbacks (
  id TEXT PRIMARY KEY, -- scb_<random>
  workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  url TEXT NOT NULL,
  secret_enc TEXT NOT NULL, -- encryptJson of the signing secret (shown once, on creation)
  enabled INTEGER NOT NULL DEFAULT 1,
  created_by TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX idx_status_callbacks_workspace ON status_callbacks (workspace_id);

-- One row per event and endpoint, inserted in the same D1 batch as the status change. The payload is the exact body
-- sent on every attempt. Pruned 30 days after the event (daily cron).
CREATE TABLE status_callback_deliveries (
  id TEXT PRIMARY KEY, -- scd_<random>
  callback_id TEXT NOT NULL REFERENCES status_callbacks(id) ON DELETE CASCADE,
  workspace_id TEXT NOT NULL,
  event_id TEXT NOT NULL, -- evt_<post id>_<revision>_<status>: the same for every endpoint and attempt
  type TEXT NOT NULL, -- post.published | post.failed | post.needs_check | callback.test
  post_id TEXT, -- NULL for callback.test
  payload TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', -- pending | delivered | failed
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL, -- pending: when to (re)try. Moved ahead while an attempt is running (a lease).
  response_status INTEGER, -- HTTP status of the last attempt (NULL: no response)
  error TEXT,
  created_at INTEGER NOT NULL,
  delivered_at INTEGER,
  UNIQUE (callback_id, event_id)
);
CREATE INDEX idx_status_callback_deliveries_due ON status_callback_deliveries (next_attempt_at) WHERE status = 'pending';
CREATE INDEX idx_status_callback_deliveries_recent ON status_callback_deliveries (callback_id, created_at);
