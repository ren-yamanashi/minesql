import type { Figure, FigureBox } from "../../redo-overview/figure";

const PAGE = { height: 110, kind: "full" as const };

const fileAt = (y: number, name: string): FigureBox[] => [
  { x: 40, y, width: 1040, height: 170, lines: [name], kind: "area" },
  { x: 60, y: y + 40, width: 190, ...PAGE, name: "FSP ヘッダー", lines: ["と extent 記述子", "ページ 0"] },
  { x: 250, y: y + 40, width: 130, ...PAGE, name: "inode", lines: ["ページ 1"] },
  { x: 380, y: y + 40, width: 330, ...PAGE, name: "ロールバックセグメントの一覧", lines: ["ページ 2"] },
  { x: 760, y: y + 40, width: 300, ...PAGE, name: "undo ログのページ" },
];

/** The two files of the undo log, each with the page that leads to its rollback segments. */
export const undoFigure: Figure = {
  label: "2 つの undo テーブルスペースのファイルの中",
  boxes: [...fileAt(100, "undo_001"), ...fileAt(340, "undo_002")],
  lines: [{ path: "M710 195 H757" }, { path: "M710 435 H757" }],
  texts: [
    { x: 40, y: 90, text: "ファイルの先頭" },
    { x: 40, y: 580, text: "続けて伸ばすと、1 回に伸ばす幅を 2 倍ずつ、256 MiB まで大きくする", isStrong: true },
    { x: 40, y: 604, text: "前に伸ばしてから 100 ミリ秒以上たっていれば、幅を半分に戻す。16 MiB より小さくはしない" },
  ],
};
