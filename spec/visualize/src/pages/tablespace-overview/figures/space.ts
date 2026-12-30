import type { Figure } from "../../redo-overview/figure";

const PAGE = { y: 210, height: 110 };
const EXTENT = { y: 176, height: 160 };
const bottom = EXTENT.y + EXTENT.height;

/** One file from its first page: the extents, how far they are managed, and where the file ends. */
export const spaceFigure: Figure = {
  label: "テーブルごとのテーブルスペースのファイルの中",
  boxes: [
    { x: 30, ...EXTENT, width: 540, name: "最初の extent", kind: "area" },
    { x: 40, ...PAGE, width: 170, name: "FSP ヘッダー", lines: ["と extent 記述子", "ページ 0"], kind: "full" },
    { x: 210, ...PAGE, width: 110, name: "inode", lines: ["ページ 1"], kind: "full" },
    { x: 320, ...PAGE, width: 130, name: "ルートページ", kind: "full" },
    { x: 450, ...PAGE, width: 110, lines: ["ほかのページ"], kind: "full" },
    { x: 580, y: 210, width: 220, height: 110, name: "extent", lines: ["ページ 64〜127"], opens: "extent" },
    { x: 820, ...PAGE, width: 90, lines: ["ゼロのまま"], kind: "free" },
    { x: 930, ...PAGE, width: 170, lines: ["空きが足りなくなると", "ファイルを伸ばす"], kind: "outside" },
    { x: 580, y: 520, width: 220, height: 80, name: "segment", lines: ["リーフノード用"], opens: "segment" },
    { x: 280, y: 520, width: 220, height: 80, name: "segment", lines: ["ブランチノード用"] },
    { x: 40, y: 520, width: 190, height: 80, name: "ページ", lines: ["16 KB"], opens: "page" },
  ],
  lines: [
    { path: `M810 120 V${bottom + 30}`, isPlain: true },
    { path: `M920 120 V${bottom + 30}`, isPlain: true },
    { path: "M690 520 V323" },
    { path: "M610 520 L530 323" },
    { path: "M390 520 V323" },
    { path: "M100 520 V323", isPlain: true, isDashed: true },
  ],
  texts: [
    { x: 40, y: 90, text: "ファイルの先頭" },
    { x: 800, y: 130, text: "フリーリミット", anchor: "end", isStrong: true },
    { x: 800, y: 150, text: "ここまでの extent を管理している", anchor: "end" },
    { x: 930, y: 130, text: "ファイルの端", isStrong: true },
    { x: 400, y: 450, text: "1 ページずつ使う" },
    { x: 700, y: 450, text: "extent ごと専有する" },
    { x: 40, y: 660, text: "小さなテーブルのファイルは、1 つの extent (64 ページ、1 MiB) より小さい" },
  ],
};
