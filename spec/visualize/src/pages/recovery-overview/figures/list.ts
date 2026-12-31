import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 64;
const ACTIVE = 220;
const COMMITTED = 380;

const restored: FigureBox[] = [
  { x: 60, y: ACTIVE, width: 220, height: HEIGHT, lines: ["進行中"], kind: "full" },
  { x: 60, y: COMMITTED, width: 220, height: HEIGHT, lines: ["コミット済み"], kind: "full" },
];

/** Where the restored transactions are put, and what reads those places after the startup. */
export const listFigure: Figure = {
  label: "復元したトランザクションを入れる一覧と、その一覧を使うもの",
  boxes: [
    { x: 40, y: 170, width: 260, height: 300, name: "復元したトランザクション", kind: "area" },
    ...restored,
    { x: 400, y: 170, width: 320, height: 300, name: "進行中の読み書きのトランザクションの一覧", kind: "area" },
    { x: 420, y: ACTIVE, width: 280, height: HEIGHT, name: "ID の配列", kind: "outside" },
    { x: 420, y: COMMITTED, width: 280, height: HEIGHT, name: "ID から引く表", kind: "outside" },
    { x: 860, y: ACTIVE, width: 220, height: HEIGHT, name: "Read View", kind: "outside" },
    { x: 860, y: COMMITTED, width: 220, height: HEIGHT, name: "暗黙のロック", kind: "outside" },
  ],
  lines: [
    { path: `M280 ${ACTIVE + 32} H417` },
    { path: `M280 ${ACTIVE + 48} H340 V${COMMITTED + 16} H417` },
    { path: `M280 ${COMMITTED + 48} H417` },
    { path: `M700 ${ACTIVE + 32} H857` },
    { path: `M860 ${COMMITTED + 32} H703` },
  ],
  texts: [
    {
      x: 40,
      y: 140,
      text: "戻し終えていないトランザクションの変更は、Read View から見えず、暗黙のロックで守られる",
      isStrong: true,
    },
    { x: 348, y: ACTIVE + 24, text: "入れる", anchor: "middle" },
    { x: 352, y: 340, text: "入れる" },
    { x: 348, y: COMMITTED + 40, text: "入れる", anchor: "middle" },
    { x: 780, y: ACTIVE + 24, text: "作るときにコピーする", anchor: "middle" },
    { x: 780, y: COMMITTED + 24, text: "判定するときに引く", anchor: "middle" },
    {
      x: 40,
      y: 540,
      text: "Read View は、作るときに ID の配列をコピーする。レコードのトランザクション ID がその中にあれば、そのバージョンは見えない",
    },
    {
      x: 40,
      y: 564,
      text: "レコードのトランザクション ID が進行中のトランザクションなら、そのトランザクションが排他のレコードロックを持つと扱う",
    },
    { x: 40, y: 588, text: "コミット済みとして復元したトランザクションは、ID の配列には入れない" },
  ],
};
