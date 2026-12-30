import type { Figure, FigureBox } from "../../redo-overview/figure";

const PART = { x: 40, width: 640, height: 130 };
const USER = { x: 830, width: 240, height: 64, kind: "outside" as const };

const cell = (at: number, y: number, lines: string[]): FigureBox => ({
  x: 64 + at * 200,
  y,
  width: 180,
  height: 60,
  lines,
  kind: "full",
});

/** The three parts of the list on the left, and who uses each on the right. */
export const listFigure: Figure = {
  label: "進行中の読み書きのトランザクションの一覧を作る 3 つと、それぞれを使う側",
  boxes: [
    { ...PART, y: 118, name: "ID の配列", kind: "area" },
    ...["98", "101", "104"].map((id, at) => cell(at, 164, [id])),
    { ...PART, y: 308, name: "ID から引く表", kind: "area" },
    cell(0, 354, ["区画", "ID 98 → T1"]),
    cell(1, 354, ["別の区画", "ID 101 → T2"]),
    cell(2, 354, ["別の区画", "ID 104 → T3"]),
    { ...PART, y: 498, name: "番号の一覧", kind: "area" },
    cell(0, 544, ["番号 103", "T4 (ID 97)"]),
    cell(1, 544, ["番号 105", "T1 (ID 98)"]),
    { ...USER, width: 280, y: 151, name: "Read View" },
    { ...USER, y: 341, name: "暗黙のロックの判定" },
  ],
  lines: [{ path: "M680 183 H827" }, { path: "M827 373 H683" }, { path: "M680 563 H1092 V218" }],
  texts: [
    { x: 40, y: 100, text: "読み書きになるときに、ID の配列と ID から引く表に入る", isStrong: true },
    { x: 753, y: 174, text: "コピーする", anchor: "middle" },
    { x: 753, y: 364, text: "ID で引く", anchor: "middle" },
    { x: 753, y: 554, text: "最小の番号", anchor: "middle" },
    { x: 753, y: 588, text: "番号の下限になる", anchor: "middle" },
    { x: 40, y: 272, text: "ID の小さい順に並ぶ" },
    { x: 40, y: 462, text: "ID で、いくつかの区画に分ける" },
    { x: 40, y: 652, text: "番号の順に並ぶ。更新 undo ログを持つトランザクションが、コミットで番号を取ったときに入る" },
    { x: 40, y: 688, text: "コミットで外す順", isStrong: true },
    { x: 40, y: 712, text: "ID の配列 → ID から引く表 → 番号の一覧。T4 は、番号の一覧から外れる前" },
    {
      x: 40,
      y: 736,
      text: "先に番号の一覧から外すと、まだ見えない変更の undo ログを、パージが消せてしまう",
    },
  ],
};
