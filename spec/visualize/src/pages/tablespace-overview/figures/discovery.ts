import type { Figure, FigureBox } from "../../redo-overview/figure";

const FOUND = { x: 440, width: 260, height: 60 };

const files: FigureBox[] = [
  ["ibdata1", "ID 0"],
  ["minesql.ibd", "ID 0xFFFFFFFE"],
  ["shop/a.ibd", "ID 5"],
].map((lines, at) => ({ ...FOUND, y: 120 + at * 80, lines, kind: "outside" }));

/** From the directories to the paths by ID, and what the paths of the dictionary are compared with. */
export const discoveryFigure: Figure = {
  label: "起動時に、ファイルとテーブルスペース ID の対応を作る手順",
  boxes: [
    {
      x: 40,
      y: 140,
      width: 280,
      height: 180,
      name: "走査するディレクトリ",
      lines: ["データディレクトリ", "データのホームディレクトリ", "undo のディレクトリ", "走査に足すディレクトリ"],
      kind: "outside",
    },
    { x: 420, y: 80, width: 300, height: 300, name: "見つけたファイル", kind: "area" },
    ...files,
    { x: 860, y: 180, width: 220, height: 100, name: "ID とパスの対応" },
    { x: 860, y: 500, width: 220, height: 80, name: "ディクショナリのパス", kind: "outside" },
    { x: 420, y: 500, width: 300, height: 80, name: "起動を止める", kind: "outside" },
  ],
  lines: [
    { path: "M320 230 H417" },
    { path: "M720 230 H857" },
    { path: "M970 280 V497" },
    { path: "M570 380 V497" },
  ],
  texts: [
    { x: 368, y: 220, text: "走査する", anchor: "middle" },
    { x: 789, y: 198, text: "先頭のページ", anchor: "middle" },
    { x: 789, y: 218, text: "の ID を読む", anchor: "middle" },
    { x: 580, y: 440, text: "同じ ID のファイルが 2 つある" },
    { x: 960, y: 420, text: "場所が違えば、", anchor: "end" },
    { x: 960, y: 440, text: "見つけた場所に直す", anchor: "end" },
    { x: 40, y: 660, text: "ファイルが見つからないテーブルスペースは、ディクショナリのパスで開く" },
  ],
};
