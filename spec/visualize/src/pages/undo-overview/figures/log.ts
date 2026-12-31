import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 56;
const RECORD = { width: 100, height: HEIGHT, lines: ["レコード"], kind: "full" as const };

const headerAt = (x: number, y: number, id: number): FigureBox => ({
  x,
  y,
  width: 150,
  height: HEIGHT,
  lines: ["undo ログヘッダー", `トランザクション ${id}`],
});

/** The undo log that the transaction 101 left. */
const keptAt = (x: number, y: number): FigureBox[] => [
  headerAt(x, y, 101),
  { x: x + 150, y, ...RECORD },
  { x: x + 250, y, ...RECORD },
];

const REUSED = { insert: 360, update: 510 };

/** The pages of one undo log, and what becomes of a kept page that another transaction uses. */
export const logFigure: Figure = {
  label: "undo ログのページと、取っておいた undo ログの使い方",
  boxes: [
    { x: 40, y: 110, width: 600, height: 120, name: "先頭ページ", kind: "area" },
    { x: 60, y: 150, width: 130, height: 64, lines: ["undo ページの", "ヘッダー"] },
    { x: 190, y: 150, width: 130, height: 64, lines: ["segment の", "ヘッダー"] },
    { x: 320, y: 150, width: 160, height: 64, name: "undo ログヘッダー" },
    { x: 480, y: 150, width: 140, height: 64, lines: ["undo ログレコード"], kind: "full" },
    { x: 740, y: 110, width: 340, height: 120, name: "続きのページ", kind: "area" },
    { x: 760, y: 150, width: 130, height: 64, lines: ["undo ページの", "ヘッダー"] },
    { x: 890, y: 150, width: 170, height: 64, lines: ["undo ログレコード"], kind: "full" },
    ...keptAt(40, REUSED.insert),
    headerAt(490, REUSED.insert, 104),
    { x: 640, y: REUSED.insert, width: 440, height: HEIGHT, lines: ["空き"], kind: "free" },
    ...keptAt(40, REUSED.update),
    ...keptAt(490, REUSED.update),
    headerAt(840, REUSED.update, 104),
    { x: 990, y: REUSED.update, width: 90, height: HEIGHT, lines: ["空き"], kind: "free" },
  ],
  lines: [
    { path: "M640 182 H737" },
    { path: `M390 ${REUSED.insert + HEIGHT / 2} H487` },
    { path: `M390 ${REUSED.update + HEIGHT / 2} H487` },
  ],
  texts: [
    { x: 690, y: 173, text: "つなぐ", anchor: "middle" },
    { x: 740, y: 254, text: "undo ログレコードが入らなければ、1 枚ずつ足す" },
    { x: 40, y: 310, text: "取っておいた undo ログを、次のトランザクションが使うとき", isStrong: true },
    { x: 40, y: REUSED.insert - 14, text: "挿入 undo ログ" },
    { x: 490, y: REUSED.insert - 14, text: "ヘッダーを上書きし、前のレコードを捨てる" },
    { x: 40, y: REUSED.update - 14, text: "更新 undo ログ" },
    { x: 490, y: REUSED.update - 14, text: "空きの位置に、新しいヘッダーを足す" },
    { x: 490, y: REUSED.update + 80, text: "前の undo ログは、History List につながったまま残る" },
    { x: 440, y: REUSED.insert + 19, text: "使う", anchor: "middle" },
    { x: 440, y: REUSED.update + 19, text: "使う", anchor: "middle" },
  ],
};
