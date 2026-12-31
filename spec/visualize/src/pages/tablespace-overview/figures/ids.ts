import type { Figure, FigureBox } from "../../redo-overview/figure";

const WHOLE = { y: 120, height: 64 };
const RESERVED = { y: 250, height: 72 };
const ID = { width: 220, height: 56 };
const COLUMNS = [220, 510, 800];
const ROWS = [490, 570];

/** The IDs of an undo tablespace of each number, from the first one through two truncations. */
const undoIds: FigureBox[] = [
  ["0xFFFFFFEF", "0xFFFFFF70", "0xFFFFFEF1"],
  ["0xFFFFFFEE", "0xFFFFFF6F", "0xFFFFFEF0"],
].flatMap((ids, row) =>
  ids.map((id, at) => ({
    ...ID,
    x: COLUMNS[at],
    y: ROWS[row],
    lines: [["最初の ID", "1 回切り捨てた後", "2 回切り捨てた後"][at], id],
    kind: "full" as const,
  })),
);

/** The whole range of the IDs with its upper end enlarged below, and how the ID of an undo tablespace changes. */
export const idsFigure: Figure = {
  label: "テーブルスペース ID の範囲と、予約した範囲の用途",
  boxes: [
    { ...WHOLE, x: 40, width: 200, lines: ["0", "システムテーブルスペース"], kind: "full" },
    {
      ...WHOLE,
      x: 240,
      width: 540,
      lines: ["テーブルごとのテーブルスペース", "最大の ID に 1 を足して振る"],
      kind: "free",
    },
    { ...WHOLE, x: 780, width: 300, lines: ["予約した範囲"], kind: "full" },
    {
      ...RESERVED,
      x: 40,
      width: 250,
      lines: ["undo テーブルスペースの範囲の", "下の 400000 個", "一時テーブルスペース (使わない)"],
      kind: "free",
    },
    {
      ...RESERVED,
      x: 290,
      width: 410,
      lines: ["0xFFFFFFF0 − 127 × 400000 から 0xFFFFFFEF まで", "undo テーブルスペース (番号 1〜127)"],
      kind: "full",
    },
    { ...RESERVED, x: 700, width: 380, lines: ["0xFFFFFFF0 以上", "redo ログと特別な ID"], kind: "full" },
    ...undoIds,
  ],
  lines: [
    { path: "M780 184 L40 247", isPlain: true, isDashed: true },
    { path: "M1080 184 V247", isPlain: true, isDashed: true },
    ...ROWS.flatMap((y) => COLUMNS.slice(1).map((x) => ({ path: `M${x - 70} ${y + 28} H${x - 3}` }))),
  ],
  texts: [
    { x: 1080, y: 108, text: "0xFFFFFFFF", anchor: "end" },
    { x: 770, y: 108, text: "振った ID が予約した範囲に入ると、テーブルの作成をエラーにする", anchor: "end" },
    { x: 700, y: 340, text: "0xFFFFFFFD: 一時テーブルスペース (使わない)" },
    { x: 700, y: 362, text: "0xFFFFFFFE: 共有テーブルスペース (minesql.ibd)" },
    { x: 700, y: 384, text: "0xFFFFFFFF: 無効" },
    { x: 40, y: 340, text: "redo ログと undo テーブルスペースの ID は、予約した範囲から取る" },
    { x: 40, y: 362, text: "一時テーブルスペースの ID の範囲は、予約だけを残す" },
    { x: 40, y: 450, text: "undo テーブルスペースは、番号ごとに 400000 個の ID を持つ", isStrong: true },
    { x: 40, y: ROWS[0] + 33, text: "番号 1" },
    { x: 40, y: ROWS[1] + 33, text: "番号 2" },
    ...ROWS.flatMap((y) =>
      COLUMNS.slice(1).map((x) => ({ x: x - 36, y: y + 18, text: "− 127", anchor: "middle" as const })),
    ),
    {
      x: 40,
      y: 664,
      text: "切り捨てで作り直すたびに、同じ番号の次の ID を使う。400000 個を使い切ったら、最初の ID に戻る",
    },
    { x: 40, y: 688, text: "番号 n の最初の ID は 0xFFFFFFF0 − n、次の ID は今の ID − 127" },
    {
      x: 40,
      y: 712,
      text: "ID から番号を求める式は ((0xFFFFFFEF − ID) mod 127) + 1。0xFFFFFF6F なら 128 mod 127 + 1 = 2",
    },
  ],
};
