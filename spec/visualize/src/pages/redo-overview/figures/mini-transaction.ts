import type { Figure, FigureBox } from "../figure";

const FIELDS = ["型", "テーブルスペース ID", "ページ番号", "型ごとの中身"];
const FIELD = { width: 150, height: 40 };

const fieldsAt = (y: number): FigureBox[] =>
  FIELDS.map((field, at) => ({ x: 40 + at * FIELD.width, y, ...FIELD, lines: [field], kind: "full" }));

/** What a mini-transaction holds, and where each of it goes at the commit, in the order of the commit. */
export const miniTransactionFigure: Figure = {
  label: "mini-transaction が持つものと、コミットの順序",
  boxes: [
    { x: 20, y: 130, width: 660, height: 590, name: "mini-transaction の中", kind: "area" },
    { x: 30, y: 170, width: 640, height: 200, name: "redo ログレコード", kind: "area" },
    ...fieldsAt(210),
    ...fieldsAt(262),
    { x: 40, y: 314, width: 600, height: 40, lines: ["並びの終わりの区切り"], kind: "full" },
    { x: 30, y: 420, width: 640, height: 120, name: "変えたページの一覧", lines: ["ページ 4、ページ 5"] },
    { x: 30, y: 570, width: 640, height: 120, name: "取ったラッチの一覧", lines: ["ページ 4、ページ 5"] },
    {
      x: 860,
      y: 190,
      width: 240,
      height: 160,
      name: "ログバッファ",
      lines: ["開始 LSN 8204", "終了 LSN 8820", "(600 バイトをコピーする例)"],
    },
    { x: 860, y: 420, width: 240, height: 120, name: "フラッシュリスト", kind: "outside" },
    { x: 860, y: 570, width: 240, height: 120, name: "ラッチを待つ別のスレッド", kind: "outside" },
  ],
  lines: [{ path: "M670 270 H857" }, { path: "M670 480 H857" }, { path: "M670 630 H857" }],
  texts: [
    { x: 765, y: 236, text: "① 領域を予約する", anchor: "middle" },
    { x: 765, y: 258, text: "② コピーする", anchor: "middle" },
    { x: 765, y: 446, text: "③ 開始 LSN と", anchor: "middle" },
    { x: 765, y: 468, text: "一緒に入れる", anchor: "middle" },
    { x: 765, y: 618, text: "④ 解放する", anchor: "middle" },
  ],
};
