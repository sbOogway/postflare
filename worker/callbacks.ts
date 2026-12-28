// Your own code, run by Postflare when something happens to a post. Change it freely and redeploy.
// A callback that throws is retried a few times, so it must be safe to run twice. It can never affect the post.

export interface PublishedPost {
  id: string;
  /** The platform's id of the post (null when it was marked as published by hand). */
  externalId: string | null;
  url: string | null;
}

/** Runs after a post is published. */
export async function onPublished(env: Env, post: PublishedPost): Promise<void> {
  // stoic-quotes: set posted_at to now, through D1's HTTP API. Posts that are not in its table match no row.
  if (!env.QUOTES_API_TOKEN) return;
  const res = await fetch(`https://api.cloudflare.com/client/v4/accounts/${env.QUOTES_ACCOUNT_ID}/d1/database/${env.QUOTES_DATABASE_ID}/query`, {
    method: "POST",
    headers: { authorization: `Bearer ${env.QUOTES_API_TOKEN}`, "content-type": "application/json" },
    body: JSON.stringify({
      sql: "UPDATE posts SET status = 'posted', posted_at = datetime('now'), post_id = ? WHERE postflare_id = ? AND status <> 'posted'",
      params: [post.externalId ?? post.id, post.id],
    }),
    signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) throw new Error(`D1 API: HTTP ${res.status}`);
}
