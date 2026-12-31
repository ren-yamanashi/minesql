import { startingPool } from "../buffer-operate/examples";
import { BLOCK, CELL, CHIP, placeBlocks, ROWS, WIDTH } from "../buffer-operate/place";
import { after } from "../buffer-operate/simulate/run";
import { nest, type Opening } from "../overview/map/nest";
import type { Box, Size } from "../../map/view";
import { href, type Route } from "../../route/route";

/** The pool that every picture of the page shows: each list has blocks, and the flush list has an order to see. */
export const pool = after(startingPool, [
  { kind: "modify", page: 6 },
  { kind: "modify", page: 1 },
]);

/** The size at which the whole picture is drawn: what uses the pool, the pool and the files on disk. */
export const size: Size = { width: 1000, height: 560 };

const AROUND = 16;

export const world: Box = {
  x: -AROUND,
  y: -AROUND,
  width: size.width + 2 * AROUND,
  height: size.height + 2 * AROUND,
};

/** The pool in the whole picture, small enough for its inside to stay out of sight until the reader comes closer. */
export const POOL_BOX: Box = { x: 380, y: 196, width: 240, height: 164 };

/** The doublewrite files in the whole picture, among the files on disk. */
export const DOUBLEWRITE_BOX: Box = { x: 380, y: 462, width: 240, height: 56 };

export const LISTS = ["table", "lru", "free", "flush"] as const;
export type ListName = (typeof LISTS)[number];

const LEFT = { x: 20, width: 780 };
const RIGHT = { x: 860, width: 240 };

/** The lists in the panel of the pool: the two that share the blocks side by side, with room between them for arrows. */
export const LIST_BOXES: Record<ListName, Box> = {
  table: { x: 20, y: 96, width: 1080, height: 90 },
  lru: { ...LEFT, y: 262, height: 196 },
  free: { ...RIGHT, y: 262, height: 196 },
  flush: { ...LEFT, y: 534, height: 104 },
};

/** The page cleaner in the panel of the pool, beside the list it writes from. */
export const CLEANER_BOX: Box = { ...RIGHT, y: 534, height: 104 };

/** The page counts in the panel of the pool, apart from the lists since no block is in them. */
export const COUNT_BOX: Box = { ...RIGHT, y: 16, height: 56 };

/** The part of the picture of the simulation that the panel of a list shows, with room for the arrows around it, in the units of that picture. */
export const ROW_VIEWS: Record<ListName, { top: number; height: number }> = {
  table: { top: ROWS.table - 54, height: CELL.height + 114 },
  lru: { top: ROWS.lru - 84, height: BLOCK.height + 200 },
  free: { top: ROWS.free - 56, height: BLOCK.height + 122 },
  flush: { top: ROWS.flush - 56, height: CHIP.height + 86 },
};

/** Where that part stands in the panel. */
export const ROW_PLACE = { x: 20, y: 70, width: 1080 };

const rowScale = ROW_PLACE.width / WIDTH;

const blocksOf: Partial<Record<ListName, readonly number[]>> = { lru: pool.lru, free: pool.free };

export const blockName = (id: number): string => `block-${id}`;

export const blockOfName = (name: string): number | undefined => {
  const [, id] = /^block-(\d+)$/.exec(name) ?? [];
  return id === undefined ? undefined : Number(id);
};

/** The blocks of a list where they stand in its panel, in the order of the list. */
export function blockBoxes(list: ListName): { id: number; box: Box }[] {
  const places = placeBlocks(pool);
  return (blocksOf[list] ?? []).map((id) => {
    const { x, y } = places.get(id) ?? { x: 0, y: 0 };
    return {
      id,
      box: {
        x: ROW_PLACE.x + x * rowScale,
        y: ROW_PLACE.y + (y - ROW_VIEWS[list].top) * rowScale,
        width: BLOCK.width * rowScale,
        height: BLOCK.height * rowScale,
      },
    };
  });
}

/** The names of the boxes gone into, from the whole picture: the pool, a list of it and a block of the list, or the doublewrite files. */
export type At = { place: string[] };

const isList = (name: string | undefined): name is ListName => LISTS.includes(name as ListName);

export const POOL = "pool";
export const DOUBLEWRITE = "doublewrite";
export const COUNT = "page-count";

function openingsOf({ place }: At): Opening<At>[] {
  const [root, list] = place;
  if (root !== POOL) return [];
  if (place.length === 1) {
    return [
      ...LISTS.map((name) => ({ at: { place: [...place, name] }, box: LIST_BOXES[name] })),
      { at: { place: [...place, COUNT] }, box: COUNT_BOX },
    ];
  }
  if (place.length !== 2 || !isList(list)) return [];
  return blockBoxes(list).map(({ id, box }) => ({ at: { place: [...place, blockName(id)] }, box }));
}

export const panels = nest<At>({
  world,
  roots: [
    { at: { place: [POOL] }, box: POOL_BOX },
    { at: { place: [DOUBLEWRITE] }, box: DOUBLEWRITE_BOX },
  ],
  openingsOf,
  keyOf: ({ place }) => place.join("/"),
});

/** The panel that the place names, or the last one on the way to it that is there. */
export const panelAt = (place: readonly string[]) =>
  panels.panelAt(place.map((_, at) => place.slice(0, at + 1).join("/")));

export const placeOf = (route: Route): string[] =>
  (route.params.get("at") ?? "").split("/").filter((name) => name !== "");

export const placeHref = (route: Route, place: readonly string[] = []): string =>
  href(route.page, { at: place.length === 0 ? undefined : place.join("/") });

export const LIST_TITLES: Record<ListName, string> = {
  table: "ページテーブル",
  lru: "LRU リスト",
  free: "フリーリスト",
  flush: "フラッシュリスト",
};

export const DOUBLEWRITE_TITLE = "ダブルライトファイル";
export const COUNT_TITLE = "インデックスごとのページ数";

/** The name of the box that the place ends in. */
export function titleOf(place: readonly string[]): string {
  const last = place.at(-1) ?? POOL;
  if (last === DOUBLEWRITE) return DOUBLEWRITE_TITLE;
  if (last === COUNT) return COUNT_TITLE;
  if (isList(last)) return LIST_TITLES[last];
  const block = blockOfName(last);
  return block === undefined ? "バッファプール" : `ブロック ${block}`;
}
