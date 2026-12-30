import type { Figure, FigureBox } from "../../redo-overview/figure";

const kinds: FigureBox[] = [
  { name: "挿入", lines: ["主キーの値"] },
  { name: "既存の行の更新", lines: ["変えたカラムの、変更前の値"] },
  { name: "削除マーク", lines: ["インデックスのキーに含まれるカラムの値"] },
  { name: "削除マークつきの行の更新", lines: ["変えたカラムの、変更前の値"] },
].map((kind, at) => ({ x: 40, y: 130 + at * 84, width: 340, height: 64, ...kind }));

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
      lines: ["値 12", "トランザクション ID 13"],
      kind: "outside",
    },
    { x: 600, y: 236, width: 390, height: 240, name: "更新 undo ログ", kind: "area" },
    { ...CHAIN, y: 272, lines: ["既存の行の更新: 変更前の値 11", "変更前のトランザクション ID 10"], kind: "full" },
    { ...CHAIN, y: 392, lines: ["既存の行の更新: 変更前の値 10", "変更前のトランザクション ID 9"], kind: "full" },
    { x: 600, y: 520, width: 390, height: 120, name: "挿入 undo ログ", kind: "area" },
    { ...CHAIN, y: 556, lines: ["挿入: 主キー 1"], kind: "full" },
  ],
  lines: [{ path: "M770 188 V269" }, { path: "M770 336 V389" }, { path: "M770 456 V553" }],
  texts: [
    { x: 40, y: 110, text: "種類と、それぞれが持つ値", isStrong: true },
    { x: 40, y: 480, text: "挿入のほかは、変更前のトランザクション ID と" },
    { x: 40, y: 502, text: "ロールバックポインタも持つ" },
    { x: 782, y: 216, text: "ロールバックポインタ" },
    { x: 782, y: 366, text: "変更前のロールバックポインタ" },
    { x: 782, y: 506, text: "変更前のロールバックポインタ" },
    { x: 40, y: 690, text: "ロールバックポインタをたどると、行の古い版を新しい順に作れる", isStrong: true },
  ],
};
