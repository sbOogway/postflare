-- "Needs review" flag of a post (POST /api/posts needsReview: true, e.g. from an AI agent): a reminder for a person to
-- look at it, not a status. The publish workflow ignores it. Cleared by signed-in people only (worker/routes/posts.ts).
ALTER TABLE posts ADD COLUMN needs_review INTEGER NOT NULL DEFAULT 0;
