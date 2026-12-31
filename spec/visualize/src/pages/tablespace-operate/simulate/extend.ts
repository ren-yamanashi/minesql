import { type Visit, visits } from "../../operate/simulate/trace";
import { DISK_EXTENTS, EXTENT, FILL_EXTENTS, LARGE_EXTENTS, LARGE_GROWTH } from "../scale";
import { extentOf, hasDescriptorPage, moveExtent, type Space, withOwner } from "../space";
import type { Trace } from "./trace";

/** Extends the file to the size, and gives whether the disk had room for it. */
export function extendTo(trace: Trace, size: number): boolean {
  if (trace.space.isDiskFull || size > DISK_EXTENTS * EXTENT) return false;
  trace.space = { ...trace.space, size };
  return true;
}

/** Extends the file by the width that its size decides, and gives whether it could. The path is that before the extension. */
export function extendFile(trace: Trace, path?: Visit[]): boolean {
  const { size } = trace.space;
  const base = Math.max(size, EXTENT);
  const isLarge = base >= LARGE_EXTENTS * EXTENT;
  const width = isLarge ? LARGE_GROWTH : 1;
  const wanted = base + width * EXTENT;
  // Extending by pages can leave a file that is a page longer than an extent
  const rest = wanted % EXTENT;
  const next = wanted - rest;
  const isExtended = extendTo(trace, next);
  const by = size < EXTENT ? `先に 1 extent まで伸ばし、続けて ${width} extent 伸ばす` : `${width} extent 伸ばす`;
  const round = `。伸ばした後の ${wanted} ページを、extent の倍数の ${next} ページに切り捨てる`;
  const flow = isExtended ? ["extend", "is-extended:yes"] : ["extend", "is-extended:no", "fail"];
  trace.show({
    path: path && [...path, ...visits("reserve-extents", ...flow)],
    text: isExtended ? `ファイルを ${size} ページから ${next} ページに伸ばす` : "ファイルを伸ばせない",
    note: `ファイルは ${size} ページなので、${by}${isExtended ? (rest > 0 ? round : "") : "ところだが、ディスクに空きが無い"}`,
    rules: [
      { rule: "extend-ibd", part: isLarge ? "otherwise" : "cases.1" },
      ...(isExtended && rest > 0 ? [{ rule: "extend-size-round" }] : []),
    ],
    focus: { part: "size" },
  });
  return isExtended;
}

/** Extends a file smaller than an extent so that the page is in it, and gives whether it could. */
export function extendToPage(trace: Trace, page: number): boolean {
  if (page < trace.space.size) return true;
  const isExtended = extendTo(trace, page + 1);
  trace.show({
    text: isExtended ? `ファイルを ${page + 1} ページに伸ばす` : "ファイルを伸ばせない",
    note: `払い出すページ ${page} が、ファイルの外にある。${isExtended ? "そのページまでファイルを伸ばす" : "ディスクに空きが無いので、割り当てはエラーになる"}`,
    rules: [{ rule: "allocate-outside-file" }],
    focus: { part: "size", pages: [page] },
  });
  return isExtended;
}

/** Initializes the descriptors after the limit, and gives the extents whose descriptors it initialized. */
function initialized(space: Space): { space: Space; extents: number[] } {
  let now = space;
  const extents: number[] = [];
  let added = 0;
  while (now.limit + EXTENT <= now.size && added < FILL_EXTENTS) {
    const extent = extentOf(now.limit);
    now = { ...now, limit: now.limit + EXTENT };
    if (hasDescriptorPage(extent)) {
      now = moveExtent(withOwner(now, extent * EXTENT, "management"), extent, { list: "freeFrag" });
    } else {
      now = moveExtent(now, extent, { list: "free" });
      added += 1;
    }
    extents.push(extent);
  }
  return { space: now, extents };
}

/** Adds extents to the FREE list from after the limit, after extending the file when little of it is left there. */
export function fill(trace: Trace): void {
  const { size, limit } = trace.space;
  const least = limit + FILL_EXTENTS * EXTENT;
  const isExtending = size < least;
  trace.show({
    text: "FREE リストが空なので、fill を始める",
    note: `フリーリミット (${limit}) + ${FILL_EXTENTS} extent は ${least} ページ。ファイルは ${size} ページで、それより${isExtending ? "小さいので、先にファイルを伸ばす" : "小さくないので、ファイルを伸ばさない"}`,
    rules: [{ rule: "refill-free-list" }, { rule: "fill-extends-file" }],
    focus: { part: "limit" },
  });
  if (isExtending) extendFile(trace);
  const { space, extents } = initialized(trace.space);
  trace.space = space;
  const free = extents.filter((extent) => !hasDescriptorPage(extent));
  const described = extents.filter(hasDescriptorPage);
  const says = [
    ...(extents.length > 0
      ? [
          `extent ${extents.join("、")} の extent 記述子を初期化する`,
          "segment ID は 0、状態は FREE、node は「なし」にする",
          "ビットマップは全ビットを 1 にする",
        ]
      : []),
    ...(free.length > 0 ? [`extent ${free.join("、")} を FREE リストに追加する`] : []),
    ...described.map((extent) => `extent ${extent} は先頭が記述子ページなので、FREE_FRAG リストに登録する`),
    extents.length === 0
      ? "フリーリミットより先に、ファイルに収まる extent が無い"
      : `フリーリミットは ${space.limit} に進む`,
  ];
  trace.show({
    text: extents.length === 0 ? "初期化できる extent が無い" : "extent 記述子を初期化する",
    note: says.join("。"),
    rules: [{ rule: "fill" }, ...(extents.length > 0 ? [{ rule: "descriptor-init" }, { rule: "no-page-number" }] : [])],
    focus: { part: "limit", extents },
  });
}
