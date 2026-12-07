import type { ScenarioBox } from "./scenario-box.ts";
import type { BoxesState, BoxesWords } from "./scenario-boxes.ts";
import type { ListState, ListWords } from "./scenario-list.ts";
import type { Scenario } from "./scenarios.ts";

/**
 * The forms of states the scenarios of the specification's modules draw as rows of boxes or as a list, written as a
 * model writes them, for the tests of reading, comparing and reading out the states.
 */

/** Tables renamed pair by pair: each box keeps its table (`id`) while its name changes. */
export const renamedTables: { words: BoxesWords; states: BoxesState[] } = {
  words: {},
  states: [
    { rows: [{ name: "テーブル", boxes: [table("a", "a"), table("b", "b")] }] },
    { rows: [{ name: "テーブル", boxes: [table("tmp", "a"), table("b", "b")] }] },
    { rows: [{ name: "テーブル", boxes: [table("tmp", "a"), table("a", "b")] }] },
    { rows: [{ name: "テーブル", boxes: [table("b", "a"), table("a", "b")] }] },
  ],
};

function table(name: string, was: string) {
  return { name: `\`${name}\``, id: was, tags: [`元の名前 \`${was}\``] };
}

/** A queue of row locks with the tag of its record: a lock made granted, then a lock that waits for it. */
export const lockQueue: { words: BoxesWords; states: BoxesState[] } = {
  words: { empty: "空", added: "作った" },
  states: [
    { rows: [{ name: "r の待機キュー", boxes: [] }], values: { "トランザクション ID": "T1", 暗黙のロック: "T1" } },
    {
      rows: [{ name: "r の待機キュー", boxes: [{ name: "T1", tags: ["X", "レコードロック", "付与済み"] }] }],
      values: { "トランザクション ID": "T1", 暗黙のロック: "なし" },
    },
    {
      rows: [
        {
          name: "r の待機キュー",
          boxes: [
            { name: "T1", tags: ["X", "レコードロック", "付与済み"] },
            { name: "T2", tags: ["X", "待っている", "待ちの相手 T1"] },
          ],
        },
      ],
      values: { "トランザクション ID": "T1", 暗黙のロック: "なし" },
    },
  ],
};

/** A queue whose granted lock is released, then the waiting locks put in order and the first of them granted. */
export const grantQueue: { words: BoxesWords; states: BoxesState[] } = {
  words: { empty: "なし", added: "並べた", removed: "解放した", moved: "先頭へ移した" },
  states: [
    queue([lock("T1", "付与済み"), lock("T2", "重み 1"), lock("T3", "重み 5"), lock("T4", "重み 3")], []),
    queue([lock("T2", "重み 1"), lock("T3", "重み 5"), lock("T4", "重み 3")], []),
    queue([lock("T2", "重み 1"), lock("T3", "重み 5"), lock("T4", "重み 3")], [order("T3"), order("T4"), order("T2")]),
    queue(
      [lock("T3", "付与済み"), lock("T2", "重み 1"), lock("T4", "重み 3")],
      [{ ...order("T3"), tags: ["済み"] }, order("T4"), order("T2")],
    ),
  ],
};

function lock(name: string, tag: string): ScenarioBox {
  return { name, tags: [tag] };
}

function order(name: string): ScenarioBox {
  return { name };
}

function queue(locks: ScenarioBox[], ordered: ScenarioBox[]): BoxesState {
  return {
    rows: [
      { name: "r の待機キュー", boxes: locks },
      { name: "並べた順", boxes: ordered },
    ],
  };
}

/** Undo log records numbered as they are written, then undone from the newest, with the savepoint as a value. */
export const undoRecords: { words: BoxesWords; states: BoxesState[] } = {
  words: {},
  states: [
    { rows: [{ boxes: [{ name: "0" }, { name: "1" }] }], values: { 開始時点のセーブポイント: "2" } },
    { rows: [{ boxes: [{ name: "0" }, { name: "1" }, { name: "2" }] }], values: { 開始時点のセーブポイント: "2" } },
    {
      rows: [{ boxes: [{ name: "0" }, { name: "1" }, { name: "2", tags: ["戻した"] }] }],
      values: { 開始時点のセーブポイント: "2" },
    },
  ],
};

/** An LRU list counted in blocks: its divider set, a page read into the old part, and a page moved to the head. */
export const lruList: { words: ListWords; states: ListState[] } = {
  words: {
    head: "先頭",
    tail: "末尾",
    unit: "ブロック",
    divider: "境目",
    parts: ["New Sublist", "Old Sublist"],
    added: "読み込んだ",
    removed: "追い出した",
    moved: "移した",
  },
  states: [
    { items: [{ count: 510 }, { name: "A" }], values: { フリーリスト: "7681" } },
    { items: [{ count: 303 }, { count: 208 }, { name: "A" }], divider: 1, values: { フリーリスト: "7680" } },
    { items: [{ count: 303 }, { name: "P" }, { count: 208 }], divider: 1, values: { フリーリスト: "7680" } },
    { items: [{ name: "P" }, { count: 303 }, { count: 208 }], divider: 2, values: { フリーリスト: "7680" } },
  ],
};

/** A flush list of pages with their LSNs: pages put at the head, and the page at the tail taken out. */
export const flushList: { words: ListWords; states: ListState[] } = {
  words: { head: "先頭", tail: "末尾", empty: "ダーティーページなし", added: "入れた", removed: "除外した" },
  states: [
    { items: [] },
    { items: [page(1, 100)] },
    { items: [page(2, 150), page(1, 100)] },
    { items: [page(2, 150)] },
  ],
};

function page(number: number, lsn: number) {
  return { name: `ページ ${number}`, tags: [`最初の変更の LSN ${lsn}`] };
}

/** The scenario of a model: the first state is the start, and each other one the state after a step. */
export function scenarioOf<State>(states: State[]): Scenario<State> {
  const [start, ...after] = states;
  if (start === undefined) throw new Error("a scenario needs a start");
  return { name: "筋書き", start, steps: after.map((state, index) => ({ action: `手順 ${index + 1}`, state })) };
}
