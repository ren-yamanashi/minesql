import type { Figure, FigureBox } from "../../redo-overview/figure";

const FIELD = { x: 60, width: 260, height: 50 };
const PAGE = { width: 46, height: 60 };

/** Which of the pages of the shared extent belong to the leaf nodes, to the branch nodes and to nobody. */
const shared: FigureBox[] = ["B", "L", "L", "B", "L", "", "", ""].map((owner, at) => ({
  x: 590 + at * PAGE.width,
  y: 136,
  ...PAGE,
  lines: owner === "" ? [] : [owner],
  kind: owner === "" ? "free" : "full",
}));

/** The inode of the segment of the leaf nodes, and what each of its fields points at. */
export const segmentFigure: Figure = {
  label: "segment の inode と、それが指すページと extent",
  boxes: [
    { x: 40, y: 100, width: 300, height: 330, name: "リーフノード用の inode", kind: "area" },
    { ...FIELD, y: 140, name: "frag ページの配列", lines: ["32 個まで"] },
    { ...FIELD, y: 230, name: "NOT_FULL リスト" },
    { ...FIELD, y: 300, name: "FULL リスト" },
    { ...FIELD, y: 370, name: "FREE リスト" },
    { x: 580, y: 100, width: 388, height: 106, name: "ほかの segment と分け合う extent", kind: "area" },
    ...shared,
    { x: 580, y: 230, width: 188, height: 50, lines: ["一部が使用中の extent"], kind: "full" },
    { x: 580, y: 300, width: 188, height: 50, lines: ["全ページが使用中の extent"], kind: "full" },
    { x: 790, y: 300, width: 188, height: 50, lines: ["全ページが使用中の extent"], kind: "full" },
    { x: 40, y: 500, width: 300, height: 100, name: "ブランチノード用の inode", lines: ["同じ欄を持つ"] },
  ],
  lines: [
    { path: "M320 165 H577" },
    { path: "M320 255 H577" },
    { path: "M320 325 H577" },
    { path: "M768 325 H787" },
    { path: "M340 550 H1030 V165 H971" },
  ],
  texts: [
    { x: 450, y: 155, text: "1 ページずつ指す", anchor: "middle" },
    { x: 450, y: 245, text: "extent ごと専有する", anchor: "middle" },
    { x: 352, y: 400, text: "全ページが空きの extent を入れるリスト。ページの割り当てが終わると空になる" },
    { x: 580, y: 90, text: "L はリーフノード用、B はブランチノード用、無印は空き" },
    { x: 690, y: 540, text: "1 ページずつ指す", anchor: "middle" },
    {
      x: 40,
      y: 680,
      text: "32 ページまでは 1 ページずつ使い、その後は extent ごと専有する。同じ segment のページが、ファイルの中で近くに並ぶ",
      isStrong: true,
    },
  ],
};
