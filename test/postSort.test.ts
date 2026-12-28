import { describe, expect, it } from "vitest";
import { postDate, sortByDate } from "../src/lib/postSort";
import type { PostDTO } from "../shared/types";

const post = (id: string, p: Partial<PostDTO>) => ({ id, status: "scheduled", createdAt: 1, updatedAt: 2, scheduledAt: null, publishedAt: null, ...p }) as PostDTO;
const ids = (posts: PostDTO[]) => posts.map((p) => p.id);

describe("postDate", () => {
  it("uses the date shown for each status", () => {
    const dates = { createdAt: 1, updatedAt: 2, scheduledAt: 3, publishedAt: 4 };
    expect(postDate(post("a", { ...dates, status: "published" }))).toBe(4);
    expect(postDate(post("a", { ...dates, status: "published", publishedAt: null }))).toBe(2);
    expect(postDate(post("a", { ...dates, status: "draft" }))).toBe(2);
    expect(postDate(post("a", { ...dates, status: "scheduled" }))).toBe(3);
    expect(postDate(post("a", { ...dates, status: "failed", scheduledAt: null }))).toBe(1);
  });
});

describe("sortByDate", () => {
  const posts = [
    post("scheduled", { scheduledAt: 20 }),
    post("draft", { status: "draft", updatedAt: 30, scheduledAt: 5 }),
    post("published", { status: "published", publishedAt: 10, scheduledAt: 40 }),
  ];

  it("sorts by the shown date in both directions without changing the input", () => {
    expect(ids(sortByDate(posts, "newest"))).toEqual(["draft", "scheduled", "published"]);
    expect(ids(sortByDate(posts, "oldest"))).toEqual(["published", "scheduled", "draft"]);
    expect(ids(posts)).toEqual(["scheduled", "draft", "published"]);
  });

  it("keeps the order of posts with the same date", () => {
    const same = [post("a", { scheduledAt: 7 }), post("b", { scheduledAt: 7 })];
    expect(ids(sortByDate(same, "newest"))).toEqual(["a", "b"]);
    expect(ids(sortByDate(same, "oldest"))).toEqual(["a", "b"]);
  });
});
