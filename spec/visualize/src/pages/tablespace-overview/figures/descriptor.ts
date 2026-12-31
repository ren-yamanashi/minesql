import type { Figure, FigureBox } from "../../redo-overview/figure";

const STEP = { y: 100, height: 80 };
const BIT = { y: 290, height: 70 };
const PART = { y: 520, height: 70 };

/** The parts of a descriptor page from its first byte, of which a later page leaves the FSP header empty. */
const partsOf = (x: number, isFirst: boolean): FigureBox[] => [
  { ...PART, x: x + 20, width: 90, name: "ヘッダー", kind: "full" },
  isFirst
    ? { ...PART, x: x + 110, width: 140, name: "FSP ヘッダー", kind: "full" }
    : { ...PART, x: x + 110, width: 140, lines: ["空けたまま"], kind: "free" },
  { ...PART, x: x + 250, width: 230, lines: ["extent 記述子の配列", "256 個"], kind: "full" },
];

const offsetsOf = (x: number) => [
  { x: x + 20, y: 608, text: "0" },
  { x: x + 110, y: 608, text: "38" },
  { x: x + 250, y: 608, text: "150 バイト目" },
];

/** From a page number to its extent descriptor and its free bit, over the two kinds of descriptor pages. */
export const descriptorFigure: Figure = {
  label: "ページ番号から extent 記述子と free bit の位置を求める計算",
  boxes: [
    { ...STEP, x: 40, width: 150, lines: ["ページ 20000", "ページ番号 p"], kind: "full" },
    { ...STEP, x: 250, width: 220, lines: ["記述子ページ", "ページ 16384"] },
    { ...STEP, x: 530, width: 220, lines: ["配列の中の番号", "56"] },
    { ...STEP, x: 810, width: 270, lines: ["extent 記述子の位置", "ページの 2390 バイト目"] },
    { ...BIT, x: 40, width: 290, lines: ["extent の中で 32 番目のページ"], kind: "full" },
    { ...BIT, x: 400, width: 280, lines: ["ビットマップの 64 ビット目", "ページ 20000 の free bit"] },
    { ...BIT, x: 750, width: 330, lines: ["ビットマップのバイトの番号 8", "バイトの中の位置 0"] },
    { x: 40, y: 470, width: 500, height: 150, lines: ["先頭の記述子ページ (ページ 0)"], kind: "area" },
    ...partsOf(40, true),
    { x: 580, y: 470, width: 500, height: 150, lines: ["2 枚目の記述子ページ (ページ 16384)"], kind: "area" },
    ...partsOf(580, false),
  ],
  lines: [
    { path: "M190 140 H247" },
    { path: "M470 140 H527" },
    { path: "M750 140 H807" },
    { path: "M115 180 V287" },
    { path: "M330 325 H397" },
    { path: "M680 325 H747" },
  ],
  texts: [
    { x: 250, y: 205, text: "p − (p mod 16384)" },
    { x: 250, y: 227, text: "= 20000 − 3616" },
    { x: 530, y: 205, text: "(p mod 16384) / 64" },
    { x: 530, y: 227, text: "= 3616 / 64 を切り捨てる" },
    { x: 810, y: 205, text: "150 + 40 × 配列の中の番号" },
    { x: 810, y: 227, text: "= 150 + 40 × 56" },
    { x: 130, y: 270, text: "3616 mod 64 = 32" },
    { x: 400, y: 385, text: "i 番目のページの free bit は、2i ビット目" },
    { x: 400, y: 407, text: "1 なら空き" },
    { x: 750, y: 385, text: "バイトの番号 = ビットの番号 / 8 = 64 / 8" },
    { x: 750, y: 407, text: "バイトの中の位置 = 64 mod 8 (下位から数える)" },
    { x: 40, y: 455, text: "記述子ページは、16384 ページごとに置く", isStrong: true },
    ...offsetsOf(40),
    ...offsetsOf(580),
    {
      x: 40,
      y: 660,
      text: "2 枚目以降の記述子ページは、FSP ヘッダーの領域を空けたままにし、extent 記述子はその後ろに並ぶ",
    },
  ],
};
