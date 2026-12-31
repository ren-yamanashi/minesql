import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 56;
const STEP = 90;
const yOf = (at: number): number => 110 + at * STEP;
const middleOf = (at: number): number => yOf(at) + HEIGHT / 2;

const STAGE = { x: 350, width: 280, height: HEIGHT };
const READ = { x: 40, width: 220, height: HEIGHT };

const stages: FigureBox[] = [
  { name: "判定", opens: "judge" },
  { name: "ページの修復", opens: "repair" },
  { name: "redo ログの適用", opens: "apply" },
  { name: "トランザクションの復元とロールバック", opens: "transactions" },
  { name: "起動の終わり", opens: "finish" },
].map((stage, at) => ({ ...STAGE, y: yOf(at), ...stage }));

const reads: FigureBox[] = [
  { lines: ["チェックポイントの LSN", "フラッシュ LSN"] },
  { name: "ダブルライトファイル" },
  { name: "redo ログファイル" },
  { name: "undo ログ" },
  { name: "DDL ログ" },
].map((read, at) => ({ ...READ, y: yOf(at), kind: "outside", ...read }));

/** The steps of a startup from the top, between what each one reads on the left and what it repairs on the right. */
export const wholeFigure: Figure = {
  label: "起動の手順と、それぞれがディスクから読むもの、直すもの",
  boxes: [
    { x: 350, y: 10, width: 130, height: 44, name: "正常終了", opens: "shutdown" },
    { x: 500, y: 10, width: 130, height: 44, name: "クラッシュ", kind: "outside" },
    { x: 20, y: 80, width: 260, height: 460, name: "ディスク", kind: "area" },
    ...reads,
    ...stages,
    { x: 750, y: 184, width: 230, height: 268, name: "ディスク", kind: "area" },
    { x: 770, y: 216, width: 190, height: 220, name: "データファイル", kind: "outside" },
  ],
  lines: [
    { path: `M415 54 V${yOf(0) - 3}` },
    { path: `M565 54 V${yOf(0) - 3}` },
    ...reads.map((_, at) => ({ path: `M260 ${middleOf(at)} H347` })),
    ...stages.slice(1).map((_, at) => ({ path: `M490 ${yOf(at) + HEIGHT} V${yOf(at + 1) - 3}` })),
    ...[1, 2, 3].map((at) => ({ path: `M630 ${middleOf(at)} H767` })),
  ],
  texts: [
    { x: 490, y: 86, text: "サーバーが起動する", anchor: "middle" },
    { x: 500, y: 187, text: "クラッシュリカバリが要る" },
    ...["比べる", "読む", "読む", "読む", "読む"].map((text, at) => ({
      x: 315,
      y: middleOf(at) - 7,
      text,
      anchor: "middle" as const,
    })),
    ...["コピーで直す", "適用して書き出す", "変更を戻す"].map((text, at) => ({
      x: 690,
      y: middleOf(at + 1) - 7,
      text,
      anchor: "middle" as const,
    })),
    { x: 645, y: 132, text: "要らなければ、ページの修復と redo ログの" },
    { x: 645, y: 152, text: "適用を行わずに、トランザクションの復元へ進む" },
    { x: 645, y: 494, text: "バックグラウンドでのロールバックと" },
    { x: 645, y: 514, text: "パージを始める" },
  ],
};
