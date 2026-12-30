import type { Figure, FigureBox } from "../../redo-overview/figure";

const WIDTH = 120;
/** The newest undo log record is at the left. */
const xOf = (number: number): number => 200 + (4 - number) * 160;
const middleOf = (number: number): number => xOf(number) + WIDTH / 2;

const recordAt = (y: number, number: number): FigureBox => ({
  x: xOf(number),
  y,
  width: WIDTH,
  height: 50,
  lines: [`番号 ${number}`],
  kind: "full",
});

const ROWS = { insert: 110, update: 190, merged: 310 };
const inserted = [3, 0];
const updated = [4, 2, 1];

/** Two undo logs read as one list from the newest record, and the order in which one record puts the indexes back. */
export const rollbackFigure: Figure = {
  label: "2 つの undo ログを 1 つの並びとして、新しい順に戻す様子",
  boxes: [
    ...inserted.map((number) => recordAt(ROWS.insert, number)),
    ...updated.map((number) => recordAt(ROWS.update, number)),
    ...[4, 3, 2, 1, 0].map((number) => recordAt(ROWS.merged, number)),
    { x: 200, y: 560, width: 200, height: 60, lines: ["undo ログレコード 1 件"], kind: "full" },
    { x: 480, y: 560, width: 220, height: 60, name: "セカンダリインデックス", lines: ["先に戻す"], kind: "outside" },
    { x: 780, y: 560, width: 220, height: 60, name: "クラスタ化インデックス", lines: ["後で戻す"], kind: "outside" },
  ],
  lines: [
    ...inserted.map((number) => ({ path: `M${middleOf(number)} ${ROWS.insert + 50} V${ROWS.merged - 3}` })),
    ...updated.map((number) => ({ path: `M${middleOf(number)} ${ROWS.update + 50} V${ROWS.merged - 3}` })),
    ...[4, 3, 2, 1].map((number) => ({
      path: `M${xOf(number) + WIDTH} ${ROWS.merged + 25} H${xOf(number - 1) - 3}`,
    })),
    { path: `M${xOf(4)} 394 H${xOf(3) + WIDTH}` },
    { path: `M${xOf(4)} 444 H${xOf(0) + WIDTH}` },
    { path: "M400 590 H477" },
    { path: "M700 590 H777" },
  ],
  texts: [
    { x: 40, y: 140, text: "挿入 undo ログ" },
    { x: 40, y: 220, text: "更新 undo ログ" },
    { x: 40, y: 340, text: "戻す順" },
    { x: xOf(4), y: 384, text: "ステートメントだけを戻す" },
    { x: xOf(2), y: 398, text: "ステートメントの開始時点の番号 (この例では 3) で止める" },
    { x: xOf(4), y: 434, text: "トランザクション全体を戻す" },
    { x: 200, y: 540, text: "1 件ごとの戻す順", isStrong: true },
    { x: 200, y: 670, text: "セカンダリインデックスは undo ログレコードを持たないので、" },
    { x: 200, y: 692, text: "クラスタ化インデックスの今の行と undo ログレコードから、戻す値を作る" },
  ],
};
