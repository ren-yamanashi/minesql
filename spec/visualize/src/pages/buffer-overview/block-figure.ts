import type { Block } from "../buffer-operate/pool";
import { OLD_SECONDS } from "../buffer-operate/scale";

/** A value that an attribute can have, with what it means for the block. */
export type Choice = { name: string; note?: string };

/** The states of a block in the order a block goes through them, with where the block is in each. */
export const STATES: Choice[] = [
  { name: "空", note: "フリーリストにある" },
  { name: "使う準備ができた", note: "フリーリストから取り出した直後" },
  { name: "ページが入っている", note: "LRU リストにある" },
];

export const IO: Choice[] = [{ name: "なし" }, { name: "読み込み中" }, { name: "書き出し中" }, { name: "固定" }];

/** The modes of the latch, with the thread that takes each. */
export const LATCHES: Choice[] = [
  { name: "なし" },
  { name: "S", note: "ページを読むスレッド" },
  { name: "X", note: "ページを変えるスレッド" },
  { name: "SX", note: "書き出すスレッドと、変えるスレッド" },
];

/** A point of an axis: how far along the axis it stands, its value, the attribute it is, and what the value decides. */
export type Mark = { at: number; value: string; name?: string; effect?: string };

/** An axis with its points, and the stretch of it that has a meaning. */
export type Axis = { marks: Mark[]; span?: { from: number; to: number; text?: string } };

const FIRST = 0.25;
const PROMOTED = 0.55;

/** The LSNs of the block on one axis: between the two are the changes that the data file does not have. */
export function lsnAxis({ oldestLsn, newestLsn }: Block): Axis {
  const newest: Mark[] =
    newestLsn === undefined
      ? []
      : [
          {
            at: 0.75,
            value: `LSN ${newestLsn}`,
            name: "最新の変更の LSN",
            effect: "書き出す前に、redo ログをここまでディスクに書く",
          },
        ];
  if (oldestLsn === undefined) return { marks: newest };
  const oldest = {
    at: FIRST,
    value: `LSN ${oldestLsn}`,
    name: "最初の変更の LSN",
    effect: "フラッシュリストの順は、この値で決まる",
  };
  return { marks: [oldest, ...newest], span: { from: FIRST, to: 0.75, text: "データファイルに書いていない変更" } };
}

/** The time of the first access on an axis, with the time from which an access promotes the block. */
export function timeAxis({ accessedAt }: Block): Axis {
  if (accessedAt === undefined) return { marks: [] };
  return {
    marks: [
      { at: FIRST, value: `${accessedAt} 秒` },
      {
        at: PROMOTED,
        value: `${accessedAt + OLD_SECONDS} 秒`,
        effect: "これ以後のアクセスで、Old Sublist から昇格する (追い出しが 1 度でも起きた後だけ)",
      },
    ],
    span: { from: PROMOTED, to: 1 },
  };
}
