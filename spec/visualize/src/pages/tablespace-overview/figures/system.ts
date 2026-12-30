import type { Figure } from "../../redo-overview/figure";

const PAGE = { y: 200, width: 210, height: 130 };

/** The pages at fixed places of the system tablespace, and who uses the last two. */
export const systemFigure: Figure = {
  label: "システムテーブルスペースの、番号が決まっているページ",
  boxes: [
    { x: 40, ...PAGE, name: "FSP ヘッダー", lines: ["と extent 記述子", "ページ 0"], kind: "full" },
    { x: 250, ...PAGE, name: "inode", lines: ["ページ 1"], kind: "full" },
    {
      x: 460,
      ...PAGE,
      width: 270,
      name: "トランザクションシステム",
      lines: ["のページ", "ページ 2"],
      kind: "full",
    },
    {
      x: 730,
      ...PAGE,
      width: 290,
      name: "ディクショナリヘッダー",
      lines: ["最後に振った ID", "ページ 3"],
      kind: "full",
    },
    { x: 40, y: 470, width: 210, height: 80, name: "正常終了", kind: "outside" },
    { x: 460, y: 470, width: 270, height: 80, name: "トランザクション", kind: "outside" },
    { x: 770, y: 470, width: 210, height: 80, name: "テーブルを作る", kind: "outside" },
  ],
  lines: [{ path: "M145 470 V333" }, { path: "M595 470 V333" }, { path: "M875 470 V333" }],
  texts: [
    { x: 40, y: 180, text: "ファイルの先頭" },
    { x: 155, y: 410, text: "ページ 0 のヘッダーに、" },
    { x: 155, y: 430, text: "フラッシュ LSN を書く" },
    { x: 605, y: 420, text: "読み書きする" },
    { x: 885, y: 410, text: "テーブル、インデックス、" },
    { x: 885, y: 430, text: "テーブルスペースに" },
    { x: 885, y: 450, text: "新しい ID を振る" },
  ],
};
