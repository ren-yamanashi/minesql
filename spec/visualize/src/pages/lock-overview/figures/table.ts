import type { Figure, FigureBox } from "../../redo-overview/figure";

const KEYS = [10, 20, 30, 40];
const WIDTH = 74;
const xOf = (at: number): number => 396 + at * 86;
const middleOf = (at: number): number => xOf(at) + WIDTH / 2;

/** The records of the page that the lock is on. */
const LOCKED = [1, 2];

const bits = KEYS.map((key, at): FigureBox => ({
  x: xOf(at),
  y: 356,
  width: WIDTH,
  height: 40,
  lines: [LOCKED.includes(at) ? "1" : "0"],
  kind: LOCKED.includes(at) ? "full" : "free",
}));
const records = KEYS.map((key, at): FigureBox => ({
  x: xOf(at),
  y: 556,
  width: WIDTH,
  height: 40,
  lines: [String(key)],
}));

/** From the page ID through the hash to the locks of the page, and from the bits of one lock to its records. */
export const tableFigure: Figure = {
  label: "ロックテーブルから行ロックを引き、ビットマップがページのレコードを指す様子",
  boxes: [
    { x: 40, y: 96, width: 230, height: 250, name: "ハッシュ", kind: "area" },
    { x: 60, y: 142, width: 190, height: 44, lines: ["ページ ID 7"], kind: "full" },
    { x: 60, y: 206, width: 190, height: 44, lines: ["ページ ID 9"], kind: "free" },
    { x: 60, y: 270, width: 190, height: 44, lines: ["ページ ID 12"], kind: "free" },
    { x: 380, y: 96, width: 366, height: 320, name: "行ロック", kind: "area" },
    {
      x: 396,
      y: 142,
      width: 332,
      height: 140,
      lines: [
        "トランザクション T1",
        "ページ ID 7",
        "モードは X",
        "種類はネクストキーロック",
        "付与済み (待っている印なし)",
      ],
    },
    { x: 396, y: 298, width: 332, height: 40, name: "ビットマップ" },
    ...bits,
    {
      x: 830,
      y: 96,
      width: 250,
      height: 186,
      name: "ほかの行ロック",
      lines: ["トランザクション T2", "ページ ID 7", "モードは S", "種類はギャップロック"],
    },
    { x: 380, y: 512, width: 366, height: 110, name: "ページ", kind: "area" },
    ...records,
  ],
  lines: [
    { path: "M250 164 H393" },
    { path: "M728 164 H827" },
    ...LOCKED.map((at) => ({ path: `M${middleOf(at)} 396 V553` })),
  ],
  texts: [
    { x: 312, y: 155, text: "引く", anchor: "middle" },
    { x: 790, y: 155, text: "次", anchor: "middle" },
    { x: 620, y: 466, text: "1 のビットに対応するレコードに、ロックがある" },
    {
      x: 40,
      y: 676,
      text: "1 つの行ロックが、同じページの複数のレコードのロックを表す。ここでは、レコード 20 と 30 のロックを 1 つで表す",
      isStrong: true,
    },
    { x: 40, y: 706, text: "ビットマップの位置は、ページ内のレコードの通し番号に対応する" },
    { x: 40, y: 732, text: "トランザクション、モード、種類のどれかが違えば、別の行ロックになる" },
  ],
};
