import { EXTENT, FRAG_LIMIT, RESERVE_FACTOR, SINGLE_RESERVE } from "../scale";
import {
  extentOf,
  freePageFrom,
  hasDescriptorPage,
  mayOwnMore,
  moveExtent,
  ownerOfExtent,
  reservedPages,
  type Segment,
  type SegmentName,
  segmentText,
  type Space,
  usedIn,
  usedPages,
  withOwner,
} from "../space";
import { extendToPage, fill } from "./extend";
import { reserveExtents } from "./reserve";
import type { Trace } from "./trace";

export type Direction = "none" | "up" | "down";
export type Request = { segment: SegmentName; hint: number; direction: Direction };

const segmentOf = (space: Space, name: SegmentName): Segment => {
  const segment = space.segments[name];
  if (segment === undefined) throw new Error(`the segment is freed: ${name}`);
  return segment;
};

/** The first of the seven cases that applies. The third one does not when it has found no extent to own. */
export function caseOf(space: Space, { segment: name, hint, direction }: Request, isThirdTried: boolean): number {
  const segment = segmentOf(space, name);
  const extent = extentOf(hint);
  const isOwned = ownerOfExtent(space, extent) === name;
  const isWithMargin = mayOwnMore(space, segment);
  if (isOwned && space.owners[hint] === undefined) return 1;
  if (space.lists.free.includes(extent) && isWithMargin) return 2;
  if (direction !== "none" && isWithMargin && !isThirdTried) return 3;
  if (isOwned && usedIn(space, extent) < EXTENT) return 4;
  if (usedPages(space, segment) < reservedPages(segment)) return 5;
  return usedPages(space, segment) < FRAG_LIMIT ? 6 : 7;
}

const CASES = [
  "ヒントのページは、この segment の専有する extent の空きページ",
  "ヒントの extent は FREE で、予約の余裕の条件を満たす",
  "方向の指定があり、予約の余裕の条件を満たす",
  "ヒントの extent は、この segment の専有する extent で、空きページが残っている",
  "使用ページ数が、予約ページ数より少ない",
  `使用ページ数が ${FRAG_LIMIT} より少ない`,
  "1 から 6 の場合の、どれにも当てはまらない",
];

function showCase(trace: Trace, { segment: name, hint }: Request, at: number): void {
  const segment = segmentOf(trace.space, name);
  const [reserved, used] = [reservedPages(segment), usedPages(trace.space, segment)];
  const margin = `予約ページ数 ${reserved} − 使用ページ数 ${used} = ${reserved - used}、${reserved} × ${RESERVE_FACTOR} / 100 = ${(reserved * RESERVE_FACTOR) / 100}`;
  trace.show({
    text: `${at} の場合に当てはまる`,
    note: `${CASES[at - 1]}。${margin}。予約の余裕の条件を${mayOwnMore(trace.space, segment) ? "満たす" : "満たさない"}`,
    rules: [
      { rule: "allocate-page", part: at === 7 ? "otherwise" : `cases.${at}` },
      { rule: "reserve-margin" },
      { rule: "reserve-factor" },
      { rule: "reserved-pages" },
    ],
    focus: { segment: name, pages: [hint] },
  });
}

const isLendable = (space: Space, extent: number): boolean => hasDescriptorPage(extent) && usedIn(space, extent) === 1;

/**
 * Makes the segment own a free extent, and gives the extent. The segment needs no look at its own FREE list, because an
 * allocation takes a page of the extent that it owns, so that none is left in the list.
 */
function ownExtent(trace: Trace, name: SegmentName): number | undefined {
  const tail = trace.space.lists.freeFrag.at(-1);
  if (tail !== undefined && isLendable(trace.space, tail)) {
    trace.space = moveExtent(trace.space, tail, { segment: name, list: "notFull" });
    trace.show({
      text: `extent ${tail} を借りる`,
      note: `FREE_FRAG リストの末尾の extent ${tail} は、記述子ページを含み、ほかのページが全て空きなので、${segmentText[name]} に貸す`,
      rules: [{ rule: "lend-search" }, { rule: "lendable-extent" }],
      focus: { segment: name, extents: [tail] },
    });
    return tail;
  }
  if (trace.space.lists.free.length === 0) fill(trace);
  const extent = trace.space.lists.free[0];
  if (extent !== undefined) own(trace, name, extent, "FREE リストの先頭の");
  return extent;
}

function own(trace: Trace, name: SegmentName, extent: number, which: string): void {
  trace.space = moveExtent(trace.space, extent, { segment: name, list: "free" });
  trace.show({
    text: `extent ${extent} を専有する`,
    note: `${which} extent ${extent} を、${segmentText[name]} の FREE リストに移す`,
    rules: [{ rule: "extent-transitions", part: "rows.segment が専有する" }],
    focus: { segment: name, extents: [extent] },
  });
}

/** Gives a page of an extent that the segment owns. */
function takeOwned(trace: Trace, name: SegmentName, page: number, why: string): number {
  const extent = extentOf(page);
  const taken = withOwner(trace.space, page, name);
  const list = usedIn(taken, extent) === EXTENT ? "full" : "notFull";
  trace.space = moveExtent(taken, extent, { segment: name, list });
  trace.show({
    text: `ページ ${page} を払い出す`,
    note: `${why}。extent ${extent} は、${segmentText[name]} の ${list === "full" ? "FULL" : "NOT_FULL"} リストに入る`,
    rules: [{ rule: "used-pages" }],
    focus: { segment: name, pages: [page] },
  });
  return page;
}

/** Moves a FREE extent to the empty FREE_FRAG list, which a fill can also give the extent of a descriptor page. */
function moveToFrag(trace: Trace, hint: number): number | undefined {
  const isHinted = trace.space.lists.free.includes(extentOf(hint));
  if (trace.space.lists.free.length === 0) fill(trace);
  const extent = isHinted ? extentOf(hint) : trace.space.lists.free[0];
  if (extent === undefined) return undefined;
  trace.space = moveExtent(trace.space, extent, { list: "freeFrag" });
  trace.show({
    text: `extent ${extent} を FREE_FRAG リストに移す`,
    note: `FREE_FRAG リストが空だったので、FREE リストから、${isHinted ? "ヒントの" : "先頭の"} extent ${extent} を取る`,
    rules: [{ rule: "frag-extent-source" }],
    focus: { extents: [extent] },
  });
  return extent;
}

/** Gives a frag page, from the extent of the hint when it is in the FREE_FRAG list. */
function takeFrag(trace: Trace, name: SegmentName, hint: number): number | undefined {
  const isByHint = trace.space.lists.freeFrag.includes(extentOf(hint));
  const [first] = trace.space.lists.freeFrag;
  const extent = isByHint ? extentOf(hint) : (first ?? moveToFrag(trace, hint));
  if (extent === undefined) return undefined;
  const page = freePageFrom(trace.space, extent, isByHint ? hint : undefined);
  if (page === undefined || !extendToPage(trace, page)) return undefined;
  const taken = withOwner(trace.space, page, name);
  const segment = segmentOf(taken, name);
  const slot = segment.frags.indexOf(undefined);
  const frags = segment.frags.map((one, at) => (at === slot ? page : one));
  const isFull = usedIn(taken, extent) === EXTENT;
  const kept: Space = { ...taken, segments: { ...taken.segments, [name]: { ...segment, frags } } };
  trace.space = isFull ? moveExtent(kept, extent, { list: "fullFrag" }) : kept;
  const hinted = `ヒントの extent ${extent} が FREE_FRAG なので、ヒントの位置以降の空きページを選ぶ`;
  const listed = `${first === undefined ? "取った" : "FREE_FRAG リストの先頭の"} extent ${extent} から、最初の空きページを選ぶ`;
  const choice = first === undefined ? [] : [{ rule: "frag-page-choice", part: isByHint ? "cases.1" : "otherwise" }];
  trace.show({
    text: `frag ページとして、ページ ${page} を払い出す`,
    note: `${isByHint ? hinted : listed}。ページ番号を inode の配列に書く${isFull ? `。extent ${extent} は全ページが使用中になり、FULL_FRAG リストに移る` : ""}`,
    rules: [...choice, { rule: "frag-sharing" }],
    focus: { segment: name, pages: [page] },
  });
  return page;
}

function takeByCase(trace: Trace, request: Request, isThirdTried = false): number | undefined {
  const { segment: name, hint, direction } = request;
  const at = caseOf(trace.space, request, isThirdTried);
  showCase(trace, request, at);
  if (at === 1) return takeOwned(trace, name, hint, "ヒントのページを、そのまま使う");
  if (at === 2) {
    own(trace, name, extentOf(hint), "ヒントの");
    return takeOwned(trace, name, hint, "専有した extent の、ヒントのページを使う");
  }
  if (at === 4) {
    const page = freePageFrom(trace.space, extentOf(hint), hint) as number;
    return takeOwned(trace, name, page, "ヒントの extent の、ヒントの位置以降の最初の空きページを使う");
  }
  if (at === 5) {
    const page = freePageFrom(trace.space, segmentOf(trace.space, name).notFull[0]) as number;
    return takeOwned(trace, name, page, "NOT_FULL リストの先頭の extent の、最初の空きページを使う");
  }
  if (at === 6) return takeFrag(trace, name, hint);
  const extent = ownExtent(trace, name);
  if (extent === undefined) return at === 3 ? takeByCase(trace, request, true) : undefined;
  if (at === 3 && direction === "down") {
    return takeOwned(trace, name, (extent + 1) * EXTENT - 1, "方向が下へなので、専有した extent の末尾のページを使う");
  }
  const first = freePageFrom(trace.space, extent) as number;
  const how = hasDescriptorPage(extent) ? "借りた" : "専有した";
  return takeOwned(trace, name, first, `${how} extent の、最初の空きページを使う`);
}

/** Gives a page to the segment, after reserving extents for the time of the request when no operation has reserved any. */
export function allocate(trace: Trace, request: Request): void {
  const { segment: name, hint } = request;
  const isReserving = trace.space.reserved === undefined;
  if (isReserving && !reserveExtents(trace, "normal", SINGLE_RESERVE, { rule: "reserve-by-single" })) {
    trace.end("予約できないので、ページの要求はテーブルスペースの満杯のエラーになる");
    return;
  }
  const { size, limit } = trace.space;
  const isKnown = hint < Math.min(size, limit);
  if (!isKnown) {
    trace.show({
      text: "ヒントを 0 に置き換える",
      note: `ページ ${hint} は、${hint >= size ? "ファイルの外" : `フリーリミット (${limit}) より先`}で、extent 記述子が無い`,
      rules: [{ rule: "hint-replace" }],
      focus: { part: hint >= size ? "size" : "limit" },
    });
  }
  const page = takeByCase(trace, { ...request, hint: isKnown ? hint : 0 });
  const held = trace.space.reserved ?? 0;
  if (page === undefined) {
    trace.show({
      text: "払い出せるページが無い",
      note: "要求は、エラーになる",
      rules: [{ rule: "refill-free-list" }],
      focus: { segment: name },
    });
  }
  if (isReserving && held > 0) {
    trace.space = { ...trace.space, reserved: undefined };
    trace.show({
      text: "予約した数を戻す",
      note: `要求が終わったので、予約した ${held} extent を戻す`,
      rules: [{ rule: "reserve-by-single" }],
      focus: { part: "reserved", pages: page === undefined ? [] : [page] },
    });
  }
  trace.end(page === undefined ? "ページの要求は、エラーになる" : `${segmentText[name]} が、ページ ${page} を受け取る`);
}
