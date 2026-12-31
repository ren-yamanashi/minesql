import type { Figure, FigureBox } from "../../redo-overview/figure";

const GAP = { x: 440, width: 250 };
const RECORD = { x: 700, width: 130 };
const HEIGHT = 56;

const KINDS = ["レコードロック", "ギャップロック", "ネクストキーロック", "挿入意図ロック"];
const KEYS = 160;
const rowOf = (kind: number): number => 260 + kind * 92;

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

/** What each kind protects on a line of keys. */
export const kindsFigure: Figure = {
  label: "行ロックの 4 つの種類が守る範囲",
  boxes: [
    { x: 300, y: KEYS, width: 130, height: HEIGHT, lines: ["レコード 10"] },
    { ...GAP, y: KEYS, height: HEIGHT, lines: ["ギャップ"], kind: "free" },
    { ...RECORD, y: KEYS, height: HEIGHT, lines: ["レコード 20"] },
    { x: 840, y: KEYS, width: 120, height: HEIGHT, lines: ["ギャップ "], kind: "free" },
    { x: 970, y: KEYS, width: 120, height: HEIGHT, lines: ["レコード 30"] },
    ...KINDS.map((name, at): FigureBox => ({ x: 30, y: rowOf(at), width: 220, height: HEIGHT, name })),
    ...bands,
  ],
  lines: [],
  texts: [{ x: 30, y: 130, text: "レコード 20 への行ロックが守る範囲", isStrong: true }],
};
