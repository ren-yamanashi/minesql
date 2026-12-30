import { DESCRIPTOR_EXTENTS, EXTENT, FRAG_LIMIT, RESERVE_FACTOR } from "./scale";

export type SegmentName = "leaf" | "branch";
export const segmentText: Record<SegmentName, string> = {
  leaf: "リーフノード用の segment",
  branch: "ブランチノード用の segment",
};

/** What a used page holds. The pages of `management` belong to no segment. */
export type Owner = SegmentName | "management";

export type SegmentList = "free" | "notFull" | "full";
export type SpaceList = "free" | "freeFrag" | "fullFrag";

/** The inode of a segment. The lists hold the numbers of extents. */
export type Segment = Record<SegmentList, readonly number[]> & {
  /** The slots of the array of frag pages. */
  frags: readonly (number | undefined)[];
};

export type Space = {
  /** The pages of the file. */
  size: number;
  /** The page before which every extent has its descriptor initialized. */
  limit: number;
  /** The owner of each used page, by the number of the page. */
  owners: Readonly<Record<number, Owner>>;
  lists: Readonly<Record<SpaceList, readonly number[]>>;
  /** A segment without an inode is freed. */
  segments: Readonly<Partial<Record<SegmentName, Segment>>>;
  /** The extents that the operations hold in reserve. It is undefined when no operation of the reader holds any. */
  reserved: number | undefined;
  isDiskFull: boolean;
};

export const INODE_PAGE = 1;
export const ROOT_PAGE = 2;

const emptySegment: Segment = {
  free: [],
  notFull: [],
  full: [],
  frags: Array.from({ length: FRAG_LIMIT }, () => undefined),
};

/** A tablespace with one B+Tree that has only its root page. Creating the second segment made the file 5 pages. */
export const startSpace = (): Space => ({
  size: 5,
  limit: EXTENT,
  owners: { 0: "management", [INODE_PAGE]: "management", [ROOT_PAGE]: "branch" },
  lists: { free: [], freeFrag: [0], fullFrag: [] },
  segments: { leaf: emptySegment, branch: { ...emptySegment, frags: [ROOT_PAGE, ...emptySegment.frags.slice(1)] } },
  reserved: undefined,
  isDiskFull: false,
});

export const extentOf = (page: number): number => Math.floor(page / EXTENT);
export const pagesOf = (extent: number): number[] => Array.from({ length: EXTENT }, (_, at) => extent * EXTENT + at);
export const hasDescriptorPage = (extent: number): boolean => extent % DESCRIPTOR_EXTENTS === 0;
export const usedIn = (space: Space, extent: number): number =>
  pagesOf(extent).filter((page) => space.owners[page] !== undefined).length;

/** The first free page of the extent at the page or after it, or else from the start of the extent. */
export function freePageFrom(space: Space, extent: number, from = extent * EXTENT): number | undefined {
  const free = pagesOf(extent).filter((page) => space.owners[page] === undefined);
  return free.find((page) => page >= from) ?? free[0];
}

export const ownerOfExtent = ({ segments }: Space, extent: number): SegmentName | undefined =>
  (["leaf", "branch"] as const).find((name) => {
    const segment = segments[name];
    return segment !== undefined && [segment.free, segment.notFull, segment.full].some((list) => list.includes(extent));
  });

export type Place = { list: SpaceList } | { segment: SegmentName; list: SegmentList };

export function placeOfExtent({ lists, segments }: Space, extent: number): Place | undefined {
  for (const list of ["free", "freeFrag", "fullFrag"] as const) if (lists[list].includes(extent)) return { list };
  for (const segment of ["leaf", "branch"] as const) {
    for (const list of ["free", "notFull", "full"] as const) {
      if (segments[segment]?.[list].includes(extent)) return { segment, list };
    }
  }
  return undefined;
}

const without = (list: readonly number[], extent: number): readonly number[] => list.filter((one) => one !== extent);

const removed = (segment: Segment | undefined, extent: number): Segment | undefined =>
  segment && {
    ...segment,
    free: without(segment.free, extent),
    notFull: without(segment.notFull, extent),
    full: without(segment.full, extent),
  };

/** Moves the extent to the tail of a list, which leaves it where it is when it is in the list already. */
export function moveExtent(space: Space, extent: number, to: Place): Space {
  const at = placeOfExtent(space, extent);
  const segmentAt = at !== undefined && "segment" in at ? at.segment : undefined;
  const segmentTo = "segment" in to ? to.segment : undefined;
  if (at?.list === to.list && segmentAt === segmentTo) return space;
  const lists = {
    free: without(space.lists.free, extent),
    freeFrag: without(space.lists.freeFrag, extent),
    fullFrag: without(space.lists.fullFrag, extent),
  };
  const segments = { leaf: removed(space.segments.leaf, extent), branch: removed(space.segments.branch, extent) };
  if (!("segment" in to)) {
    return { ...space, lists: { ...lists, [to.list]: [...lists[to.list], extent] }, segments };
  }
  const segment = segments[to.segment];
  if (segment === undefined) throw new Error(`the segment is freed: ${to.segment}`);
  return {
    ...space,
    lists,
    segments: { ...segments, [to.segment]: { ...segment, [to.list]: [...segment[to.list], extent] } },
  };
}

export const withOwner = (space: Space, page: number, owner: Owner): Space => ({
  ...space,
  owners: { ...space.owners, [page]: owner },
});

export function withoutOwner(space: Space, page: number): Space {
  const { [page]: _, ...owners } = space.owners;
  return { ...space, owners };
}

export const fragsOf = ({ frags }: Segment): number[] => frags.filter((page) => page !== undefined);

export function reservedPages(segment: Segment): number {
  const extents = segment.free.length + segment.notFull.length + segment.full.length;
  return fragsOf(segment).length + EXTENT * extents;
}

export function usedPages(space: Space, segment: Segment): number {
  const inNotFull = segment.notFull.reduce((sum, extent) => sum + usedIn(space, extent), 0);
  return fragsOf(segment).length + EXTENT * segment.full.length + inNotFull;
}

/** Whether so few pages of the segment are unused that it may own another extent. */
export function mayOwnMore(space: Space, segment: Segment): boolean {
  const [reserved, used] = [reservedPages(segment), usedPages(space, segment)];
  return reserved - used < (reserved * RESERVE_FACTOR) / 100 && used >= FRAG_LIMIT;
}

/** The extents after the limit that are expected to become FREE. */
export function extentsOverLimit({ size, limit }: Space): number {
  const over = Math.max(Math.floor((size - limit) / EXTENT), 0);
  return over === 0 ? 0 : over - 1 - Math.floor((over - 1) / DESCRIPTOR_EXTENTS);
}

export const freeExtents = (space: Space): number => space.lists.free.length + extentsOverLimit(space);
