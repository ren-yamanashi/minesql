import type { Figure } from "../../redo-overview/figure";

const VERSION = { width: 220, height: 64 };
const JUDGED = { y: 236, width: 220, height: 40 };
const COLUMNS = [40, 400, 760];

/** The way from the newest version to the one that is seen, its end without one, and the way from a secondary index. */
export const readFigure: Figure = {
  label: "Consistent Read が、見えるバージョンを選ぶ手順",
  boxes: [
    {
      ...VERSION,
      x: 40,
      y: 124,
      name: "B+Tree のレコード",
      lines: ["値 12、トランザクション ID 103"],
      kind: "outside",
    },
    { ...VERSION, x: 400, y: 124, lines: ["1 つ前のバージョン", "値 11、トランザクション ID 101"], kind: "full" },
    { ...VERSION, x: 760, y: 124, lines: ["2 つ前のバージョン", "値 10、トランザクション ID 90"], kind: "full" },
    ...COLUMNS.map((x, at) => ({ ...JUDGED, x, lines: [at < 2 ? "見えない" : "見えるので、このバージョンを返す"] })),
    {
      ...VERSION,
      x: 40,
      y: 372,
      name: "B+Tree のレコード",
      lines: ["値 40、トランザクション ID 103"],
      kind: "outside",
    },
    { ...VERSION, x: 400, y: 372, name: "挿入 undo ログ", lines: ["1 つ前のバージョンは無い"], kind: "outside" },
    { ...VERSION, x: 760, y: 372, lines: ["行はなかったものとして扱う"] },
    {
      x: 40,
      y: 536,
      width: 260,
      height: 64,
      name: "セカンダリインデックス",
      lines: ["ページの最大のトランザクション ID"],
      kind: "outside",
    },
    { x: 600, y: 516, width: 380, height: 40, lines: ["クラスタ化インデックスを引き直さずに読む"] },
    {
      x: 600,
      y: 600,
      width: 380,
      height: 64,
      name: "クラスタ化インデックス",
      lines: ["主キーで引き直し、上の手順でバージョンを選ぶ"],
      kind: "outside",
    },
  ],
  lines: [
    ...COLUMNS.map((x) => ({ path: `M${x + 110} 188 V${JUDGED.y - 3}` })),
    ...COLUMNS.slice(1).map((x) => ({ path: `M${x - 140} 156 H${x - 3}` })),
    { path: "M260 404 H397" },
    { path: "M620 404 H757" },
    { path: "M300 553 H450 V536 H597" },
    { path: "M300 583 H450 V632 H597" },
  ],
  texts: [
    { x: 40, y: 104, text: "見えない下限が 101 で、一覧が空の Read View で読むとき", isStrong: true },
    ...COLUMNS.slice(1).map((x) => ({
      x: x - 71,
      y: 146,
      text: "undo ログから作る",
      anchor: "middle" as const,
    })),
    { x: 162, y: 216, text: "判定する" },
    { x: 522, y: 216, text: "判定する" },
    { x: 882, y: 216, text: "判定する" },
    { x: 40, y: 306, text: "選んだバージョンに削除マークが付いていれば、行を返さない" },
    { x: 40, y: 352, text: "見えないバージョンのロールバックポインタが、挿入 undo ログを指すとき", isStrong: true },
    { x: 329, y: 394, text: "指す", anchor: "middle" },
    { x: 40, y: 496, text: "セカンダリインデックスから読むとき", isStrong: true },
    { x: 462, y: 526, text: "見えると決まる" },
    { x: 462, y: 654, text: "見えると決まらない" },
  ],
};
