import type { Figure } from "../../redo-overview/figure";

const STRIP = { y: 110, height: 170 };
const STEP = { width: 270, height: 70 };

/** The three parts of a page, and what a write puts in the first and the last that a read checks. */
export const pageFigure: Figure = {
  label: "ページの中と、書くときと読むときのチェックサム",
  boxes: [
    {
      x: 40,
      ...STRIP,
      width: 330,
      name: "ヘッダー",
      lines: ["チェックサム、Page LSN", "ページ番号、前後のページ番号", "ページ型", "テーブルスペース ID など"],
      kind: "full",
    },
    { x: 370, ...STRIP, width: 460, name: "本体", lines: ["中身は、ページ型で決まる"] },
    {
      x: 830,
      ...STRIP,
      width: 250,
      name: "トレーラー",
      lines: ["チェックサム", "Page LSN の下位 4 バイト"],
      kind: "full",
    },
    { x: 40, y: 400, ...STEP, name: "Page LSN を書く" },
    { x: 420, y: 400, ...STEP, name: "チェックサムを計算して書く" },
    { x: 800, y: 400, ...STEP, name: "データファイルに書く" },
    { x: 40, y: 560, ...STEP, name: "データファイルから読む" },
    { x: 420, y: 560, ...STEP, name: "照合する", lines: ["Page LSN の下位 4 バイトと", "チェックサム"] },
    { x: 800, y: 560, ...STEP, lines: ["合わなければ、破損した", "ページとして扱う"], kind: "outside" },
  ],
  lines: [
    { path: "M310 435 H417" },
    { path: "M690 435 H797" },
    { path: "M310 595 H417" },
    { path: "M690 595 H797" },
    { path: "M175 400 V283" },
    { path: "M555 400 V330 H290 V283" },
    { path: "M690 415 H740 V330 H955 V283" },
  ],
  texts: [
    { x: 205, y: 98, text: "38 バイト", anchor: "middle" },
    { x: 955, y: 98, text: "8 バイト", anchor: "middle" },
    { x: 40, y: 380, text: "ページを書くとき", isStrong: true },
    { x: 40, y: 540, text: "ページを読むとき", isStrong: true },
    { x: 420, y: 320, text: "ヘッダーとトレーラーに同じ値を書く" },
  ],
};
