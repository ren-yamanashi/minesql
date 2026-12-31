import type { Figure } from "../../redo-overview/figure";

const HEIGHT = 64;
const FLAG = "ディクショナリを変更していた";

const rows = [
  { y: 210, state: ["進行中", FLAG], restored: ["進行中", FLAG], fate: ["1 番目に、変更をすべて戻す"] },
  { y: 310, state: ["解放する"], restored: ["コミット済み"], fate: ["1 番目と同じときに、後始末をする"] },
  { y: 476, state: ["進行中"], restored: ["進行中"], fate: ["2 番目に、変更をすべて戻す"] },
];

/** The transactions made again from the undo logs, and the thread and the order in which each is rolled back. */
export const transactionsFigure: Figure = {
  label: "undo ログの状態から作り直すトランザクションと、それを戻すスレッド",
  boxes: [
    { x: 40, y: 170, width: 260, height: 390, name: "undo ログ", kind: "area" },
    { x: 400, y: 170, width: 260, height: 390, name: "復元したトランザクション", kind: "area" },
    { x: 760, y: 170, width: 330, height: 220, name: "起動の手順のスレッド", kind: "area" },
    { x: 760, y: 436, width: 330, height: 124, name: "バックグラウンドでのロールバックのスレッド", kind: "area" },
    {
      x: 370,
      y: 600,
      width: 320,
      height: 60,
      name: "進行中の読み書きのトランザクションの一覧",
      kind: "outside",
      opens: "list",
    },
    ...rows.flatMap(({ y, state, restored, fate }) => [
      { x: 60, y, width: 220, height: HEIGHT, lines: state, kind: "full" as const },
      { x: 420, y, width: 220, height: HEIGHT, lines: restored, kind: "full" as const },
      { x: 780, y, width: 290, height: HEIGHT, lines: fate },
    ]),
  ],
  lines: [
    ...rows.flatMap(({ y }) => [{ path: `M280 ${y + HEIGHT / 2} H417` }, { path: `M640 ${y + HEIGHT / 2} H777` }]),
    { path: "M925 390 V433" },
    { path: "M530 560 V597" },
  ],
  texts: [
    ...rows.map(({ y }) => ({ x: 350, y: y + HEIGHT / 2 - 8, text: "作り直す", anchor: "middle" as const })),
    { x: 937, y: 417, text: "DDL ログの再生の後に始める" },
    { x: 542, y: 584, text: "入れる" },
    {
      x: 40,
      y: 694,
      text: "作り直したトランザクションが変えたレコードは、トランザクション ID による暗黙のロックで守られる。行ロックは作り直さない",
    },
    { x: 40, y: 742, text: "状態が「取っておく」の undo ログからは、トランザクションを作らない" },
    { x: 40, y: 718, text: "戻す処理は通常のロールバックと同じで、最後にコミットと同じ手順で終える" },
  ],
};
