import type { Figure } from "../../redo-overview/figure";

const RECORD = { x: 60, width: 280, height: 90, lines: ["キー 25", "トランザクション ID 101 (T1)"] };
const LOCK = { y: 564, width: 260, height: 80 };

/** A record that only its transaction ID protects, over the same record after another transaction has asked for it. */
export const implicitFigure: Figure = {
  label: "暗黙のロックが、ほかのトランザクションの要求で通常の行ロックに変わる様子",
  boxes: [
    { ...RECORD, y: 154, name: "T1 が挿入したレコード", kind: "full" },
    { x: 480, y: 124, width: 600, height: 150, name: "ロックテーブル", kind: "area" },
    { x: 500, y: 174, width: 560, height: 70, lines: ["このレコードの行ロックは無い"], kind: "free" },
    { x: 60, y: 354, width: 280, height: 60, name: "T2 の要求", lines: ["FOR UPDATE で読む"], kind: "outside" },
    { ...RECORD, y: 558, name: "T1 が挿入したレコード", kind: "full" },
    { x: 480, y: 514, width: 600, height: 170, name: "ロックテーブル", kind: "area" },
    { ...LOCK, x: 500, name: "T1 のレコードロック", lines: ["X、付与済み"], kind: "full" },
    { ...LOCK, x: 800, name: "T2 のレコードロック", lines: ["X、待っている"], kind: "free" },
  ],
  lines: [
    { path: "M200 354 V247" },
    { path: "M340 370 H630 V561" },
    { path: "M340 398 H400 V474 H930 V561" },
    { path: "M800 604 H763" },
  ],
  texts: [
    { x: 60, y: 104, text: "T1 が挿入した後", isStrong: true },
    { x: 212, y: 306, text: "1. トランザクション ID を見て、T1 が進行中だと知る" },
    { x: 642, y: 444, text: "2. T1 の代わりに、T1 の行ロックを作る" },
    { x: 942, y: 500, text: "3. 自分の要求" },
    { x: 60, y: 494, text: "T2 が要求した後", isStrong: true },
    { x: 780, y: 672, text: "T2 は T1 を待つ", anchor: "middle" },
    {
      x: 60,
      y: 724,
      text: "行ロックを作るのは、行ロックが要る場面になってからなので、ほかのトランザクションが触れないレコードには作らずに済む",
    },
    { x: 60, y: 750, text: "T1 が自分の挿入したレコードを FOR UPDATE で読むときも、同じように行ロックに変える" },
  ],
};
