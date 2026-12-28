import type { PostDTO } from "../../shared/types";

export type DateSort = "newest" | "oldest";

type Dated = Pick<PostDTO, "status" | "publishedAt" | "updatedAt" | "scheduledAt" | "createdAt">;

/** The date the Posts page shows for a post: published, last edited (drafts) or scheduled. */
export function postDate(p: Dated): number {
  if (p.status === "published") return p.publishedAt ?? p.updatedAt;
  if (p.status === "draft") return p.updatedAt;
  return p.scheduledAt ?? p.createdAt;
}

/** Sorted copy; posts with the same date keep their order. */
export function sortByDate<T extends Dated>(posts: T[], sort: DateSort): T[] {
  const sign = sort === "oldest" ? 1 : -1;
  return [...posts].sort((a, b) => sign * (postDate(a) - postDate(b)));
}
