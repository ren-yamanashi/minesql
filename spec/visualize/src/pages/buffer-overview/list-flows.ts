import { BLOCK, CELL, CHIP, pageX, placeBlocks, placeFlush, ROWS, sublistsOf } from "../buffer-operate/place";
import { midpointOf, type Pool } from "../buffer-operate/pool";
import { OLD_SECONDS, PAGES } from "../buffer-operate/scale";
import type { ListName } from "./levels";

/** What comes into a list or goes out of it: an arrow with its head at the end of the path, and the text beside it. */
export type Flow = {
  path: string;
  /** The start or the middle of the text, and the baseline of its first line. */
  x: number;
  y: number;
  anchor: "start" | "middle";
  lines: string[];
};

const down = (x: number, from: number, to: number, lines: string[]): Flow => ({
  path: `M${x} ${from} V${to}`,
  x,
  y: from - 6,
  anchor: "middle",
  lines,
});

function tableFlows(pool: Pool): Flow[] {
  const pages = Array.from({ length: PAGES }, (_, at) => at + 1);
  const hit = pages.find((page) => pool.table[page] !== undefined);
  const miss = pages.find((page) => pool.table[page] === undefined);
  const bottom = ROWS.table + CELL.height;
  const around = (page: number, found: string): Flow[] => {
    const x = pageX(page) + CELL.width / 2;
    return [
      down(x, ROWS.table - 30, ROWS.table - 4, [`ページ ${page} を要求`]),
      { path: `M${x} ${bottom + 4} V${bottom + 30}`, x, y: bottom + 44, anchor: "middle", lines: [found] },
    ];
  };
  return [
    ...(hit === undefined ? [] : around(hit, `ある: ブロック ${pool.table[hit]} のページを返す`)),
    ...(miss === undefined ? [] : around(miss, "無い: ディスクから読み込む")),
  ];
}

function lruFlows(pool: Pool): Flow[] {
  if (pool.lru.length === 0) return [];
  const places = placeBlocks(pool);
  const leftOf = (id: number | undefined): number => (id === undefined ? 0 : (places.get(id)?.x ?? 0));
  const bottom = ROWS.lru + BLOCK.height;
  const right = leftOf(pool.lru.at(-1)) + BLOCK.width;
  const evicted: Flow = {
    path: `M${right + 4} ${ROWS.lru + BLOCK.height / 2} h34`,
    x: right + 6,
    y: ROWS.lru + BLOCK.height / 2 + 18,
    anchor: "start",
    lines: ["空きブロックが無いとき、", "末尾から追い出す"],
  };
  const sublists = sublistsOf(pool);
  if (sublists === undefined) return [evicted];
  const head = leftOf(pool.lru[0]) + BLOCK.width / 2;
  const first = leftOf(pool.lru[midpointOf(pool)]);
  // Right of the name of the midpoint, which stands below the first block of the Old Sublist
  const old = first + BLOCK.width / 2 + 14;
  // Right after the first block of the Old Sublist: past its right edge by the space a block has on each side
  const read = first + BLOCK.width + (first - sublists.old.from);
  return [
    // Ends above the names of the sublists, since the name of a sublist of two blocks stands at the same x
    down(read, ROWS.lru - 66, ROWS.lru - 36, [
      "ディスクから読み込むページのブロックは、Old Sublist の先頭のブロックの直後に入る",
    ]),
    {
      path: `M${old} ${bottom + 4} C${old} ${bottom + 96} ${head} ${bottom + 96} ${head} ${bottom + 6}`,
      x: (old + head) / 2,
      y: bottom + 90,
      anchor: "middle",
      lines: [
        `最初のアクセスから ${OLD_SECONDS} 秒以上たってアクセスされると、先頭へ昇格する`,
        "(追い出しが 1 度でも起きた後だけ)",
      ],
    },
    evicted,
  ];
}

function freeFlows(pool: Pool): Flow[] {
  const [head] = pool.free;
  const place = head === undefined ? undefined : placeBlocks(pool).get(head);
  if (place === undefined) return [];
  const x = place.x + BLOCK.width / 2;
  const bottom = ROWS.free + BLOCK.height;
  return [
    {
      path: `M${x} ${ROWS.free - 4} V${ROWS.free - 34}`,
      x: place.x,
      y: ROWS.free - 40,
      anchor: "start",
      lines: ["ページを読み込むときに、先頭のブロックを取る"],
    },
    {
      path: `M${x} ${bottom + 40} V${bottom + 6}`,
      x: place.x,
      y: bottom + 54,
      anchor: "start",
      lines: ["ページを追い出して空いたブロックは、先頭に戻る"],
    },
  ];
}

function flushFlows(pool: Pool): Flow[] {
  const places = placeFlush(pool);
  const head = places.get(pool.flush[0] ?? 0);
  const tail = places.get(pool.flush.at(-1) ?? 0);
  if (head === undefined || tail === undefined) return [];
  const right = tail.x + CHIP.width;
  const middle = ROWS.flush + CHIP.height / 2;
  return [
    {
      path: `M${head.x + CHIP.width / 2} ${ROWS.flush - 36} V${ROWS.flush - 5}`,
      x: head.x,
      y: ROWS.flush - 42,
      anchor: "start",
      lines: ["クリーンなページが変更されてダーティーになると、先頭に入る"],
    },
    {
      path: `M${right + 4} ${middle} h34`,
      x: right + 44,
      y: middle + 4,
      anchor: "start",
      lines: ["ページクリーナーが、末尾 (ダーティーになったのが一番古いブロック) から", "ディスクへ書き出す"],
    },
  ];
}

const FLOWS: Record<ListName, (pool: Pool) => Flow[]> = {
  table: tableFlows,
  lru: lruFlows,
  free: freeFlows,
  flush: flushFlows,
};

/** The arrows around the row of a list, in the units of the picture of the simulation. */
export const flowsOf = (list: ListName, pool: Pool): Flow[] => FLOWS[list](pool);
