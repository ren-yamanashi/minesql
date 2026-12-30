import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 66;
const STEP = 84;
const yOf = (at: number): number => 118 + at * STEP;
const middleOf = (at: number): number => yOf(at) + HEIGHT / 2;

const files: FigureBox[] = [
  { name: "テーブルごとのテーブルスペース", lines: ["テーブル A のファイル"], opens: "space" },
  { name: "テーブルごとのテーブルスペース", lines: ["テーブル B のファイル"] },
  { name: "共有テーブルスペース", lines: ["minesql.ibd"] },
  { name: "undo テーブルスペース", lines: ["2 つのファイル"], opens: "undo" },
  { name: "システムテーブルスペース", lines: ["ibdata1 (ID 0)"], opens: "system" },
].map((file, at) => ({ x: 350, y: yOf(at), width: 320, height: HEIGHT, ...file }));

const stored: FigureBox[] = [
  { lines: ["テーブル A"] },
  { lines: ["テーブル B"] },
  { name: "ディクショナリテーブル" },
  { name: "undo ログ" },
].map((from, at) => ({ x: 30, y: yOf(at), width: 180, height: HEIGHT, kind: "outside", ...from }));

/** What is stored in which file, with the work on the files above and the buffer pool that reads the pages on the right. */
export const wholeFigure: Figure = {
  label: "テーブルの行と undo ログが入るファイル",
  boxes: [
    { x: 340, y: 8, width: 180, height: 44, name: "テーブルを作る、消す", opens: "ddl" },
    { x: 540, y: 8, width: 130, height: 44, name: "起動時の発見", opens: "discovery" },
    { x: 330, y: 86, width: 360, height: 460, name: "ディスク", kind: "area" },
    ...files,
    ...stored,
    { x: 800, y: yOf(0), width: 170, height: yOf(4) + HEIGHT - yOf(0), name: "バッファプール", kind: "outside" },
  ],
  lines: [
    { path: "M360 52 V83" },
    { path: "M560 52 V83" },
    ...stored.map((_, at) => ({ path: `M210 ${middleOf(at)} H347` })),
    { path: `M690 ${middleOf(1)} H797` },
    { path: `M800 ${middleOf(3)} H693` },
  ],
  texts: [
    { x: 370, y: 72, text: "ファイルを作る、消す" },
    { x: 570, y: 72, text: "ID を読む" },
    ...stored.map((_, at) => ({ x: 270, y: middleOf(at) - 8, text: "格納する", anchor: "middle" as const })),
    { x: 745, y: middleOf(1) - 8, text: "ページを読む", anchor: "middle" },
    { x: 745, y: middleOf(3) - 8, text: "ページを書く", anchor: "middle" },
  ],
};
