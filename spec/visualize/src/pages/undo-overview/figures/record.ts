import type { Figure, FigureBox } from "../../redo-overview/figure";

const CHANGED = "変えたカラムの、変更前の値";
const KEYS = "キーのカラムを変えたら、キーのカラムの値も";

const held = [
  { name: "挿入", lines: ["主キーの値だけ"] },
  { name: "既存の行の更新", lines: [CHANGED, KEYS] },
  { name: "削除マーク", lines: ["インデックスのキーに含まれるカラムの値"] },
  { name: "削除マークつきの行の更新", lines: [CHANGED, KEYS] },
].map((kind) => ({ ...kind, height: kind.lines.length === 1 ? 64 : 78 }));

const GAP = 20;

const kinds: FigureBox[] = held.map((kind, at) => ({
  x: 40,
  y: 130 + held.slice(0, at).reduce((sum, { height }) => sum + height + GAP, 0),
  width: 340,
  ...kind,
}));

const CHAIN = { x: 620, width: 300, height: 64 };

/** The four kinds of the records on the left, and the changes of one row linked from the newest on the right. */
export const recordFigure: Figure = {
  label: "undo ログレコードの種類と、1 つの行の変更のつながり",
  boxes: [
    ...kinds,
    {
      ...CHAIN,
      y: 110,
      height: 78,
      name: "B+Tree のレコード",
      lines: ["値 120", "トランザクション ID 104"],
      kind: "outside",
    },
    { x: 600, y: 226, width: 390, height: 120, name: "更新 undo ログ", kind: "area" },
    { ...CHAIN, y: 262, lines: ["既存の行の更新: 変更前の値 110", "変更前のトランザクション ID 101"], kind: "full" },
    { x: 600, y: 376, width: 390, height: 120, name: "更新 undo ログ", kind: "area" },
    { ...CHAIN, y: 412, lines: ["既存の行の更新: 変更前の値 100", "変更前のトランザクション ID 90"], kind: "full" },
    { x: 600, y: 526, width: 390, height: 120, name: "挿入 undo ログ", kind: "area" },
    { ...CHAIN, y: 562, lines: ["挿入: 主キー 10", "トランザクション 90 の終了後は読まれない"], kind: "full" },
  ],
  lines: [{ path: "M770 188 V259" }, { path: "M770 326 V409" }, { path: "M770 476 V559" }],
  texts: [
    { x: 40, y: 110, text: "種類と、それぞれが持つ値", isStrong: true },
    { x: 40, y: 508, text: "どの種類も、主キーの値を持つ" },
    { x: 40, y: 530, text: "挿入のほかは、変更前のトランザクション ID と" },
    { x: 40, y: 552, text: "ロールバックポインタも持つ" },
    { x: 976, y: 248, text: "トランザクション 104", anchor: "end" },
    { x: 976, y: 398, text: "トランザクション 101", anchor: "end" },
    { x: 976, y: 548, text: "トランザクション 90", anchor: "end" },
    { x: 782, y: 212, text: "ロールバックポインタ" },
    { x: 782, y: 366, text: "変更前のロールバックポインタ" },
    { x: 782, y: 516, text: "変更前のロールバックポインタ" },
    { x: 40, y: 690, text: "ロールバックポインタをたどると、行の古いバージョンを新しい順に作れる", isStrong: true },
  ],
};
