import type { Figure, FigureBox } from "../../redo-overview/figure";

const ID = { left: 190, width: 90, y: 250, height: 56 };
const FIRST = 98;
const xOf = (id: number): number => ID.left + (id - FIRST) * ID.width;
const middleOf = (id: number): number => xOf(id) + ID.width / 2;

const ids = [98, 99, 100, 101, 102, 103, 104, 105, 106];
const HIDDEN = [100, 103, 105, 106];
const ACTIVE = [100, 103];

const idAt = (id: number): FigureBox => ({
  ...ID,
  x: xOf(id),
  lines: [String(id), HIDDEN.includes(id) ? "見えない" : "見える"],
  kind: HIDDEN.includes(id) ? "free" : "full",
});

const STEP = { y: 490, width: 200, height: 56 };
const steps = [
  { x: 40, lines: ["必ず見える上限より", "小さいか、自分の ID か"], result: "見える" },
  { x: 300, lines: ["見えない下限以上か"], result: "見えない" },
  { x: 560, lines: ["一覧が空か"], result: "見える" },
  { x: 820, lines: ["一覧に無いか"], result: "見える" },
];

/** What a Read View holds on the scale of the transaction IDs, and the order in which it judges an ID. */
export const viewFigure: Figure = {
  label: "トランザクション ID の目盛りの上の Read View と、可視性の判定の順",
  boxes: [
    { x: xOf(100) - 85, y: 116, width: 170, height: 56, name: "必ず見える上限", lines: ["100"] },
    { x: xOf(105) - 85, y: 116, width: 170, height: 56, name: "見えない下限", lines: ["105"] },
    ...ids.map(idAt),
    { x: xOf(100), y: 366, width: xOf(104) - xOf(100), height: 56, name: "進行中の ID の一覧", lines: ["100 と 103"] },
    ...steps.map(({ x, lines }) => ({ ...STEP, x, lines })),
    ...steps.map(({ x, result }) => ({ x, y: 594, width: 90, height: 34, lines: [result] })),
    { x: 930, y: 594, width: 90, height: 34, lines: ["見えない"] },
  ],
  lines: [
    { path: `M${xOf(100)} 172 V${ID.y - 3}` },
    { path: `M${xOf(105)} 172 V${ID.y - 3}` },
    ...ACTIVE.map((id) => ({ path: `M${middleOf(id)} 366 V${ID.y + ID.height + 3}` })),
    ...steps.slice(1).map(({ x }) => ({ path: `M${x - 60} ${STEP.y + 28} H${x - 3}` })),
    ...steps.map(({ x }) => ({ path: `M${x + 45} ${STEP.y + STEP.height} V591` })),
    { path: `M975 ${STEP.y + STEP.height} V591` },
  ],
  texts: [
    { x: 40, y: 282, text: "トランザクション ID" },
    { x: xOf(100) - 12, y: 216, text: "これより小さい ID は見える", anchor: "end" },
    { x: xOf(105) + 12, y: 216, text: "これ以上の ID は見えない" },
    { x: xOf(104) + 12, y: 398, text: "Read View を作った時点で進行中だった" },
    { x: 40, y: 466, text: "判定の順", isStrong: true },
    ...steps.slice(1).map(({ x }) => ({ x: x - 32, y: STEP.y + 19, text: "いいえ", anchor: "middle" as const })),
    ...steps.map(({ x }) => ({ x: x + 57, y: 574, text: "はい" })),
    { x: 963, y: 574, text: "いいえ", anchor: "end" },
    { x: 40, y: 662, text: "作ったトランザクションの ID も持つ。この ID は一覧に入れず、自分の変更はいつも見える" },
    {
      x: 40,
      y: 686,
      text: "REPEATABLE READ では最初の Consistent Read で 1 度だけ作り、READ COMMITTED ではステートメントごとに作る",
    },
  ],
};
