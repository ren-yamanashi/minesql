import type { Figure, FigureLine } from "../../redo-overview/figure";

const WIDTH = 200;
const COLUMNS = ["undo ログ", "トランザクション", "一覧", "行ロック", "redo ログ"];
const xOf = (column: number): number => 24 + column * 218;
const middleOf = (column: number): number => xOf(column) + WIDTH / 2;

type Step = { column: number; y: number; height: number; lines: string[] };

const steps: Step[] = [
  { column: 0, y: 120, height: 52, lines: ["undo ログの状態を書き換え、", "更新なら History List へ"] },
  { column: 1, y: 204, height: 52, lines: ["mini-transaction を", "コミットする"] },
  { column: 2, y: 288, height: 72, lines: ["ID の配列から外し、", "Read View を閉じ、", "状態をコミット済みにする"] },
  { column: 2, y: 388, height: 52, lines: ["ID から引く表と", "番号の一覧から外す"] },
  { column: 3, y: 468, height: 52, lines: ["行ロックを", "すべて解放する"] },
  { column: 0, y: 546, height: 52, lines: ["挿入 undo ログを解放するか、", "取っておく"] },
  { column: 1, y: 626, height: 44, lines: ["状態を未開始に戻す"] },
  { column: 4, y: 700, height: 52, lines: ["コミットの LSN まで", "同期する"] },
];

const lines = steps.slice(1).map((to, at): FigureLine => {
  const from = steps[at];
  if (from.column === to.column) return { path: `M${middleOf(to.column)} ${from.y + from.height} V${to.y - 3}` };
  const side = from.column < to.column ? xOf(from.column) + WIDTH : xOf(from.column);
  return { path: `M${side} ${from.y + from.height / 2} H${middleOf(to.column)} V${to.y - 3}` };
});

/** The steps of a commit from top to bottom, each in the column of what it works on. */
export const commitFigure: Figure = {
  label: "書き込んだトランザクションのコミットの順と、コミットが成り立つ時点",
  boxes: steps.map(({ column, y, height, lines: texts }) => ({
    x: xOf(column),
    y,
    width: WIDTH,
    height,
    lines: texts,
  })),
  lines,
  texts: [
    ...COLUMNS.map((text, column) => ({
      x: middleOf(column),
      y: 102,
      text,
      anchor: "middle" as const,
      isStrong: true,
    })),
    { x: middleOf(1) + 12, y: 150, text: "更新 undo ログがあれば、状態を書き換える前にトランザクション番号を取る" },
    { x: middleOf(2) + 12, y: 234, text: "ここで、ファイル上の構造でのコミットが成り立つ", isStrong: true },
    { x: middleOf(3) + 12, y: 418, text: "ID の配列より後に、番号の一覧から外す" },
    { x: middleOf(3) + 12, y: 548, text: "ロックを待っていたトランザクションは、" },
    { x: middleOf(3) + 12, y: 570, text: "ここから、同期を待たずに進む" },
    { x: xOf(4) - 12, y: 732, text: "ここで、コミットが永続になる", anchor: "end", isStrong: true },
  ],
};
