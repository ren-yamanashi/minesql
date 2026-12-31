import {
  extentOf,
  fragsOf,
  hasDescriptorPage,
  INODE_PAGE,
  moveExtent,
  ownerOfExtent,
  pagesOf,
  type Place,
  ROOT_PAGE,
  type SegmentName,
  segmentText,
  type Space,
  usedIn,
  withoutOwner,
} from "../space";
import type { Trace } from "./trace";

const LIST_TEXT = { free: "FREE", notFull: "NOT_FULL", full: "FULL", freeFrag: "FREE_FRAG", fullFrag: "FULL_FRAG" };

/** Where the extent goes when a page of it became free, and the row of the rule that says so. */
function placeAfterFree(space: Space, extent: number): { to: Place; row: string } {
  const owner = ownerOfExtent(space, extent);
  const isLent = owner !== undefined && hasDescriptorPage(extent);
  const row = owner === undefined ? "frag ページ" : isLent ? "貸し出した extent のページ" : "専有する extent のページ";
  if (isLent && usedIn(space, extent) === 1) return { to: { list: "freeFrag" }, row };
  if (usedIn(space, extent) === 0) return { to: { list: "free" }, row };
  return { to: owner === undefined ? { list: "freeFrag" } : { segment: owner, list: "notFull" }, row };
}

/** Frees a frag page, or a page of an extent that a segment owns. */
export function freePage(trace: Trace, page: number): void {
  const owner = trace.space.owners[page] as SegmentName;
  const extent = extentOf(page);
  const isFrag = ownerOfExtent(trace.space, extent) === undefined;
  trace.show({
    text: `ページ ${page} が使用中であることを確かめる`,
    note: `extent ${extent} の extent 記述子で、ページ ${page} の free bit は、使用中を示している`,
    rules: [{ rule: "free-check" }],
    focus: { segment: owner, pages: [page] },
  });
  trace.space = isFrag ? withoutFrag(trace.space, owner, page) : withoutOwner(trace.space, page);
  trace.show({
    text: `ページ ${page} の free bit を、空きに戻す`,
    note: isFrag ? "ページ番号を、inode の frag ページの配列から外す" : "ページの中身には書かない",
    rules: [{ rule: "free-page" }],
    focus: { segment: owner, pages: [page] },
  });
  const { to, row } = placeAfterFree(trace.space, extent);
  const moved = moveExtent(trace.space, extent, to);
  const whose = "segment" in to ? `${segmentText[to.segment]} の` : "テーブルスペースの";
  const list = `${whose} ${LIST_TEXT[to.list]} リスト`;
  const isMoved = moved !== trace.space;
  trace.space = moved;
  trace.show({
    text: isMoved ? `extent ${extent} を、${list}に移す` : `extent ${extent} は、${list}に残る`,
    note: `extent ${extent} の使用中のページは ${usedIn(moved, extent)}`,
    rules: [{ rule: "free-return-extent", part: `rows.${row}` }],
    focus: { segment: "segment" in to ? to.segment : undefined, extents: [extent] },
  });
  trace.end(`ページ ${page} は空きになる`);
}

function withoutFrag(space: Space, name: SegmentName, page: number): Space {
  const segment = space.segments[name];
  if (segment === undefined) return space;
  const frags = segment.frags.map((one) => (one === page ? undefined : one));
  return { ...withoutOwner(space, page), segments: { ...space.segments, [name]: { ...segment, frags } } };
}

function withoutInode(space: Space, name: SegmentName): Space {
  const segments = { ...space.segments, [name]: undefined };
  const isAllUnused = segments.leaf === undefined && segments.branch === undefined;
  return { ...(isAllUnused ? withoutOwner(space, INODE_PAGE) : space), segments };
}

/** Frees an extent of the segment, or else its last frag page, and the inode once nothing is left. */
function freeStep(trace: Trace, name: SegmentName): void {
  const segment = trace.space.segments[name];
  if (segment === undefined) return;
  const extent = [...segment.full, ...segment.notFull, ...segment.free][0];
  const frag = fragsOf(segment).at(-1);
  let text = "解放するページが無い";
  if (extent !== undefined) {
    const freed = pagesOf(extent)
      .filter((page) => trace.space.owners[page] === name)
      .reduce(withoutOwner, trace.space);
    trace.space = moveExtent(freed, extent, { list: hasDescriptorPage(extent) ? "freeFrag" : "free" });
    text = `extent ${extent} を解放する`;
  } else if (frag !== undefined) {
    const freed = withoutFrag(trace.space, name, frag);
    trace.space = moveExtent(freed, extentOf(frag), placeAfterFree(freed, extentOf(frag)).to);
    text = `frag ページ ${frag} を解放する`;
  }
  const isEmpty = extent === undefined && fragsOf(trace.space.segments[name] ?? segment).length === 0;
  if (isEmpty) trace.space = withoutInode(trace.space, name);
  const isInodePageFreed = trace.space.owners[INODE_PAGE] === undefined;
  trace.show({
    text: `${segmentText[name]}: ${text}`,
    note: [
      isEmpty ? "segment が空になったので、inode を未使用に戻す" : "inode を戻すかは、次の回に確かめる",
      ...(isInodePageFreed ? ["inode ページの全ての inode が未使用になったので、inode ページも解放する"] : []),
    ].join("。"),
    rules: [
      { rule: "free-btree-order" },
      { rule: "free-segment-step" },
      ...(isInodePageFreed ? [{ rule: "free-inode-page" }] : []),
    ],
    focus: {
      segment: name,
      extents: extent === undefined ? [] : [extent],
      pages: extent === undefined && frag !== undefined ? [frag] : [],
    },
  });
}

/** Looks at the page of the segment header, which is the root page for both segments, before the segment is freed. */
function checkHeader(trace: Trace, name: SegmentName): void {
  trace.show({
    text: `${segmentText[name]}: segment header のあるページ ${ROOT_PAGE} が使用中であることを確かめる`,
    note: `extent ${extentOf(ROOT_PAGE)} の extent 記述子で、ページ ${ROOT_PAGE} の free bit は、使用中を示している`,
    rules: [{ rule: "free-segment-header-free" }],
    focus: { segment: name, pages: [ROOT_PAGE] },
  });
  if (trace.space.segments[name] !== undefined) return;
  trace.show({
    text: `${segmentText[name]}: 解放済みとみなして終える`,
    note: "inode は既に未使用",
    rules: [{ rule: "free-segment-done" }],
    focus: { segment: name },
  });
}

/**
 * Frees the segment of the leaf nodes and then that of the branch nodes, one extent or one frag page at a time. With
 * `stop` it ends once the segment of the leaf nodes is freed.
 */
export function dropTree(trace: Trace, stop?: "leaf"): void {
  for (const name of stop === "leaf" ? (["leaf"] as const) : (["leaf", "branch"] as const)) {
    checkHeader(trace, name);
    while (trace.space.segments[name] !== undefined) freeStep(trace, name);
  }
  trace.end(
    stop === "leaf"
      ? `${segmentText.leaf} のページは空きになり、${segmentText.branch} は残る`
      : "B+Tree の全てのページが空きになり、専有していた extent はテーブルスペースに戻る",
  );
}
