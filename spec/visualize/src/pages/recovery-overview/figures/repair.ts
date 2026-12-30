import type { Figure } from "../../redo-overview/figure";

const HEIGHT = 72;

const cases = [
  { y: 276, page: "チェックサムの合わないページ", copy: "正しいコピー", result: "コピーを元の位置に書く" },
  { y: 366, page: "全部 0 のページ", copy: "正しいコピー", result: "コピーを元の位置に書く" },
  { y: 456, page: "チェックサムの合わないページ", copy: "破損したコピー", result: "起動を止める" },
  { y: 546, page: "全部 0 のページ", copy: "破損したコピー", result: "何もしない" },
];

/** What becomes of a page of a data file, by the page and its copy. */
export const repairFigure: Figure = {
  label: "データファイルのページとコピーの状態から決まる、ページの直し方",
  boxes: [
    { x: 430, y: 150, width: 240, height: 46, name: "ダブルライトファイル", kind: "outside" },
    { x: 40, y: 240, width: 300, height: 392, name: "データファイル", kind: "area" },
    { x: 400, y: 240, width: 300, height: 392, name: "メモリ", kind: "area" },
    ...cases.flatMap(({ y, page, copy, result }) => [
      { x: 70, y, width: 240, height: HEIGHT, lines: [page], kind: "free" as const },
      {
        x: 430,
        y,
        width: 240,
        height: HEIGHT,
        lines: [copy],
        kind: copy === "正しいコピー" ? ("full" as const) : ("free" as const),
      },
      { x: 800, y, width: 260, height: HEIGHT, lines: [result] },
    ]),
  ],
  lines: [
    { path: "M550 196 V237" },
    ...cases.flatMap(({ y }) => [
      { path: `M310 ${y + HEIGHT / 2} H430`, isPlain: true },
      { path: `M670 ${y + HEIGHT / 2} H797` },
    ]),
  ],
  texts: [
    { x: 560, y: 222, text: "起動時に、コピーをメモリに読む" },
    ...cases.map(({ y }) => ({ x: 370, y: y + HEIGHT / 2 - 8, text: "比べる", anchor: "middle" as const })),
    {
      x: 40,
      y: 664,
      text: "テーブルスペースを開くたびに、そのページをコピーと比べる。直してから、redo ログを適用する",
    },
  ],
};
