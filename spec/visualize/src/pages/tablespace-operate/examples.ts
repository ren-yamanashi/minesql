import { EXTENT, FRAG_LIMIT } from "./scale";
import type { Direction } from "./simulate/allocate";
import { after, type Operation } from "./simulate/run";
import { pagesOf, type Space, startSpace } from "./space";

export type Example = { title: string; space: Space; operation: Operation };

const request = (hint: number, direction: Direction = "up"): Operation => ({
  kind: "allocate",
  segment: "leaf",
  hint,
  direction,
});

/** The state after requests of the leaf segment, each with the page that the one before got as its hint. */
function grown(count: number): { space: Space; last: number } {
  let space = startSpace();
  let last = 0;
  for (let at = 0; at < count; at += 1) {
    const { owners } = space;
    space = after(space, [request(last)]);
    last = Number(
      Object.keys(space.owners).find(
        (page) => owners[Number(page)] === undefined && space.owners[Number(page)] === "leaf",
      ),
    );
  }
  return { space, last };
}

const small = grown(FRAG_LIMIT);
/** The leaf segment has used the pages of the extent 1 but the last one. */
const large = grown(FRAG_LIMIT + EXTENT - 1);
/** Four extents are left in the file, and the disk has no room for more. */
const filled = after(grown(FRAG_LIMIT + 1).space, [{ kind: "disk", isFull: true }]);

export const examples: readonly Example[] = [
  { title: "小さなテーブルが、frag ページを使う", space: startSpace(), operation: request(0) },
  { title: `${FRAG_LIMIT + 1} ページ目から、extent を専有する`, space: small.space, operation: request(small.last) },
  {
    title: "使っていないページが少なくなると、次の extent を専有する",
    space: large.space,
    operation: request(large.last),
  },
  {
    title: "extent の全てのページが空くと、テーブルスペースに戻る",
    space: after(
      large.space,
      pagesOf(1)
        .slice(0, -2)
        .map((page) => ({ kind: "free", page })),
    ),
    operation: { kind: "free", page: pagesOf(1).at(-2) as number },
  },
  {
    title: "ディスクに空きが無いと、通常の予約は失敗する",
    space: filled,
    operation: { kind: "reserve", as: "normal", extents: 2 },
  },
  {
    title: "ディスクに空きが無くても、片付けの予約はできる",
    space: filled,
    operation: { kind: "reserve", as: "cleanup", extents: 2 },
  },
  { title: "B+Tree を消す", space: large.space, operation: { kind: "drop" } },
  {
    title: "B+Tree を消す操作が途中で止まった後に、もう 1 度消す",
    space: after(large.space, [{ kind: "drop", stop: "leaf" }]),
    operation: { kind: "drop" },
  },
];
