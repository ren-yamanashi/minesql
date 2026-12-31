import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 60;
const STEP = 84;
const yOf = (at: number): number => 100 + at * STEP;
const middleOf = (at: number): number => yOf(at) + HEIGHT / 2;

const steps: FigureBox[] = [
  { name: "テーブルスペース ID を振る", opens: "ids" },
  { name: "ファイルの削除を記録する" },
  { name: "ファイルを作る" },
  { name: "先頭のページを書く" },
  { name: "segment とルートページを作る", opens: "segment" },
  { name: "ルートページ番号を書き戻す" },
].map((step, at) => ({ x: 40, y: yOf(at), width: 280, height: HEIGHT, ...step }));

const FILE = { x: 480, height: HEIGHT };

/** The steps that make the file of a table from the top, with what each one writes, and what a drop does below. */
export const ddlFigure: Figure = {
  label: "テーブルを作るときと消すときの、ファイルの変化",
  boxes: [
    ...steps,
    { ...FILE, y: yOf(0), width: 260, name: "ディクショナリヘッダー", kind: "outside" },
    { ...FILE, y: yOf(1), width: 260, name: "DDL ログ", kind: "outside" },
    { ...FILE, y: yOf(2), width: 260, lines: ["中身の無いファイル"], kind: "free" },
    { ...FILE, y: yOf(3), width: 180, name: "FSP ヘッダー", lines: ["と extent 記述子"], kind: "full" },
    { ...FILE, y: yOf(4), width: 180, name: "FSP ヘッダー", lines: ["と extent 記述子"], kind: "full" },
    { ...FILE, x: 660, y: yOf(4), width: 110, name: "inode", kind: "full" },
    { ...FILE, x: 770, y: yOf(4), width: 140, name: "ルートページ", kind: "full" },
    { ...FILE, y: yOf(5), width: 260, name: "テーブルの定義", kind: "outside" },
    { x: 40, y: 660, width: 280, height: HEIGHT, name: "ファイルの削除を記録する" },
    { x: 480, y: 660, width: 180, height: HEIGHT, name: "コミットする", kind: "outside" },
    { x: 820, y: 660, width: 260, height: HEIGHT, name: "記録を再生し、ファイルを消す" },
  ],
  lines: [
    ...steps.slice(1).map((_, at) => ({ path: `M180 ${yOf(at) + HEIGHT} V${yOf(at + 1) - 3}` })),
    ...steps.map((_, at) => ({ path: `M320 ${middleOf(at)} H477` })),
    { path: "M320 690 H477" },
    { path: "M660 690 H817" },
  ],
  texts: [
    { x: 40, y: 88, text: "テーブルを作る", isStrong: true },
    { x: 40, y: 644, text: "テーブルを消す", isStrong: true },
    { x: 400, y: middleOf(0) - 8, text: "最大値を書く", anchor: "middle" },
    { x: 400, y: middleOf(1) - 8, text: "先に書く", anchor: "middle" },
    { x: 760, y: middleOf(1) - 5, text: "途中で失敗したら、この記録で" },
    { x: 760, y: middleOf(1) + 15, text: "ファイルを消す" },
    { x: 400, y: middleOf(5) - 8, text: "書く", anchor: "middle" },
  ],
};
