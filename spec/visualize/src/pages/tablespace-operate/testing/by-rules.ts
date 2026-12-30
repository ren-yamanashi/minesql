import type { Request } from "../simulate/allocate";
import type { SegmentName, Space } from "../space";

// The numbers and the conditions are written out again from the rules, and none are taken from the simulation, so that an
// error there does not change what the tests expect.
const EXTENT = 8;
const DESCRIPTOR_EXTENTS = 4;
const FRAG_LIMIT = 4;

const isUsed = ({ owners }: Space, page: number): boolean => owners[page] !== undefined;
const pagesIn = (extent: number): number[] => Array.from({ length: EXTENT }, (_, at) => extent * EXTENT + at);
const usedOf = (space: Space, extent: number): number => pagesIn(extent).filter((page) => isUsed(space, page)).length;
const isDescribed = (extent: number): boolean => extent % DESCRIPTOR_EXTENTS === 0;
const firstFree = (space: Space, extent: number, from = 0): number | undefined => {
  const free = pagesIn(extent).filter((page) => !isUsed(space, page));
  return free.find((page) => page >= from) ?? free[0];
};

function ownedExtents({ segments }: Space, name: SegmentName): readonly number[] {
  const segment = segments[name];
  return segment === undefined ? [] : [...segment.free, ...segment.notFull, ...segment.full];
}

const fragPages = ({ segments }: Space, name: SegmentName): number[] =>
  (segments[name]?.frags ?? []).filter((page) => page !== undefined);

/** The free extents by `free-extent-count`. */
export function countFree({ size, limit, lists }: Space): number {
  const after = Math.max(0, Math.floor((size - limit) / EXTENT));
  if (after === 0) return lists.free.length;
  return lists.free.length + after - 1 - Math.floor((after - 1) / DESCRIPTOR_EXTENTS);
}

/** The extents that `reserve-kinds` leaves for others. */
export const countKept = (size: number, kind: "normal" | "cleanup"): number =>
  kind === "normal" ? 2 + Math.floor((Math.floor(size / EXTENT) * 2) / 200) : 0;

/** The part of `allocate-page` that applies, the page that it gives, and the part of `frag-page-choice` if it is used. */
export type Expected = { part: string; page: number | undefined; fragPart?: string };

/** The first FREE extent, or else the first one that a fill would put in the list. */
function nextFree({ lists, limit }: Space): number {
  const next = limit / EXTENT;
  return lists.free[0] ?? (isDescribed(next) ? next + 1 : next);
}

function expectedFrag(space: Space, hint: number): Expected {
  const part = "cases.6";
  const hinted = Math.floor(hint / EXTENT);
  const { free, freeFrag } = space.lists;
  if (freeFrag.includes(hinted)) return { part, page: firstFree(space, hinted, hint), fragPart: "cases.1" };
  if (freeFrag.length > 0) return { part, page: firstFree(space, freeFrag[0]), fragPart: "otherwise" };
  return { part, page: (free.includes(hinted) ? hinted : nextFree(space)) * EXTENT };
}

/** The hint by `hint-replace`. */
export const knownHint = ({ size, limit }: Space, hint: number): number => (hint < size && hint < limit ? hint : 0);

/** What the rules give for a request with a known hint. The third case is tried when it has found no extent before. */
export function expectedPage(space: Space, request: Request, isThirdTried: boolean): Expected {
  const { segment: name, hint, direction } = request;
  const hinted = Math.floor(hint / EXTENT);
  const owned = ownedExtents(space, name);
  const frags = fragPages(space, name).length;
  const reserved = frags + EXTENT * owned.length;
  const used = frags + owned.reduce((sum, extent) => sum + usedOf(space, extent), 0);
  const isWithMargin = reserved - used < (reserved * 12.5) / 100 && used >= FRAG_LIMIT;

  const tail = space.lists.freeFrag.at(-1);
  const isLent = tail !== undefined && isDescribed(tail) && usedOf(space, tail) === 1;
  const own = isLent ? tail : nextFree(space);

  if (owned.includes(hinted) && !isUsed(space, hint)) return { part: "cases.1", page: hint };
  if (space.lists.free.includes(hinted) && isWithMargin) return { part: "cases.2", page: hint };
  if (direction !== "none" && isWithMargin && !isThirdTried) {
    const page = direction === "down" ? own * EXTENT + EXTENT - 1 : firstFree(space, own);
    return { part: "cases.3", page };
  }
  if (owned.includes(hinted) && usedOf(space, hinted) < EXTENT) {
    return { part: "cases.4", page: firstFree(space, hinted, hint) };
  }
  if (used < reserved) return { part: "cases.5", page: firstFree(space, space.segments[name]!.notFull[0]) };
  if (used < FRAG_LIMIT) return expectedFrag(space, hint);
  return { part: "otherwise", page: firstFree(space, own) };
}

/** The row of `free-return-extent` for a page that is about to be freed. */
export function expectedRow(space: Space, page: number): string {
  const extent = Math.floor(page / EXTENT);
  if (fragPages(space, space.owners[page] as SegmentName).includes(page)) return "rows.frag ページ";
  return isDescribed(extent) ? "rows.貸し出した extent のページ" : "rows.専有する extent のページ";
}
