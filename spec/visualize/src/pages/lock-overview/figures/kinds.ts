import type { Figure, FigureBox } from "../../redo-overview/figure";

const GAP = { x: 440, width: 250 };
const RECORD = { x: 700, width: 130 };
const HEIGHT = 40;

const KINDS = ["レコードロック", "ギャップロック", "ネクストキーロック", "挿入意図ロック"];
const rowOf = (kind: number): number => 174 + kind * 52;

const bands: FigureBox[] = [
  { ...RECORD, y: rowOf(0), height: HEIGHT, lines: ["レコードを守る"], kind: "full" },
  { ...GAP, y: rowOf(1), height: HEIGHT, lines: ["ギャップを守る"], kind: "full" },
  {
    x: GAP.x,
    y: rowOf(2),
    width: RECORD.x + RECORD.width - GAP.x,
    height: HEIGHT,
    lines: ["レコードと、その前のギャップを守る"],
    kind: "full",
  },
  { ...GAP, y: rowOf(3), height: HEIGHT, lines: ["ギャップへの挿入を待つ"], kind: "free" },
];

/** Whether the request of the row waits for the lock of the column. */
const WAITS = [
  [true, false, true, false],
  [false, false, false, false],
  [true, false, true, false],
  [false, true, true, false],
];
const COLUMN = 195;
const columnOf = (held: number): number => 260 + held * (COLUMN + 10);
const lineOf = (asked: number): number => 528 + asked * 48;

/** What each kind protects on a line of keys, and under it which of them wait for which. */
export const kindsFigure: Figure = {
  label: "行ロックの 4 つの種類が守る範囲と、重なったときに待つか",
  boxes: [
    { x: 300, y: 114, width: 130, height: HEIGHT, lines: ["レコード 10"] },
    { ...GAP, y: 114, height: HEIGHT, lines: ["ギャップ"], kind: "free" },
    { ...RECORD, y: 114, height: HEIGHT, lines: ["レコード 20"] },
    { x: 840, y: 114, width: 120, height: HEIGHT, lines: ["ギャップ "], kind: "free" },
    { x: 970, y: 114, width: 120, height: HEIGHT, lines: ["レコード 30"] },
    ...KINDS.map((name, at): FigureBox => ({ x: 30, y: rowOf(at), width: 220, height: HEIGHT, name })),
    ...bands,
    { x: 30, y: 480, width: 220, height: HEIGHT, lines: ["要求 (行)、相手の行ロック (列)"], kind: "outside" },
    ...KINDS.map((name, at): FigureBox => ({
      x: columnOf(at),
      y: 480,
      width: COLUMN,
      height: HEIGHT,
      lines: [name],
      kind: "outside",
    })),
    ...KINDS.flatMap((name, asked): FigureBox[] => [
      { x: 30, y: lineOf(asked), width: 220, height: HEIGHT, lines: [name], kind: "outside" },
      ...WAITS[asked].map((waits, held): FigureBox => ({
        x: columnOf(held),
        y: lineOf(asked),
        width: COLUMN,
        height: HEIGHT,
        lines: [waits ? "待つ" : "待たない"],
        kind: waits ? "full" : "free",
      })),
    ]),
  ],
  lines: [],
  texts: [
    { x: 30, y: 94, text: "レコード 20 への行ロックが守る範囲", isStrong: true },
    { x: 30, y: 422, text: "ほかのトランザクションの行ロックと重なったときに待つか", isStrong: true },
    { x: 30, y: 446, text: "S と S は両立するので、待たない。どちらかが X のときは、種類の組で決まる" },
    { x: 30, y: 748, text: "上端レコードへの要求は、挿入意図ロックでなければ、何も待たない" },
  ],
};
