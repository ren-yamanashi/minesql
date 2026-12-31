import type { Figure } from "../../redo-overview/figure";

const STEP = { y: 150, height: 60 };
const CASE = { x: 560, width: 250, height: 60 };
const LIST = { y: 335, width: 200, height: 60 };
const HEADER = { x: 60, width: 400, height: 50 };
const INODE = { x: 700, width: 360, height: 50 };

/** The steps that make a segment, for the two segments of a B+Tree, over what the root page has afterwards. */
export const createSegmentFigure: Figure = {
  label: "segment を作る手順と、B+Tree のルートページから inode をたどる道筋",
  boxes: [
    { ...STEP, x: 40, width: 180, lines: ["inode を確保する"] },
    { x: 270, y: 140, width: 230, height: 80, lines: ["segment ID を振る", "FSP ヘッダーの値を 1 進める"] },
    { ...CASE, y: 100, lines: ["最初のページを割り当てる"] },
    { ...CASE, y: 220, lines: ["ページを割り当てない", "ルートページを指定して作る"], kind: "free" },
    { ...STEP, x: 900, width: 190, lines: ["segment header を書く"] },
    { x: 40, y: 300, width: 480, height: 120, name: "FSP ヘッダー", kind: "area" },
    { ...LIST, x: 60, lines: ["空きのある", "inode ページのリスト"] },
    { ...LIST, x: 300, lines: ["満杯の", "inode ページのリスト"] },
    { x: 40, y: 525, width: 440, height: 190, name: "ルートページ", kind: "area" },
    { ...HEADER, y: 580, lines: ["ブランチノード用の segment header"], kind: "full" },
    { ...HEADER, y: 645, lines: ["リーフノード用の segment header"], kind: "full" },
    { x: 680, y: 525, width: 400, height: 190, name: "inode", kind: "area" },
    { ...INODE, y: 580, name: "ブランチノード用の inode", kind: "full" },
    { ...INODE, y: 645, name: "リーフノード用の inode", kind: "full" },
  ],
  lines: [
    { path: "M220 180 H267" },
    { path: "M500 170 H530 V130 H557" },
    { path: "M500 190 H530 V250 H557" },
    { path: "M810 130 H995 V147" },
    { path: "M810 250 H995 V213" },
    { path: "M200 210 V332" },
    { path: "M460 605 H697" },
    { path: "M460 670 H697" },
  ],
  texts: [
    { x: 560, y: 90, text: "segment header を置くページの指定が無い" },
    { x: 560, y: 178, text: "割り当てられなければ、inode を未使用に戻す" },
    { x: 560, y: 210, text: "指定がある: リーフノード用の segment" },
    { x: 270, y: 240, text: "ID は 1 から振る" },
    { x: 270, y: 262, text: "未使用の inode は、segment ID が 0" },
    {
      x: 1090,
      y: 306,
      text: "segment header は、テーブルスペース ID と、inode のページ番号と位置を持つ",
      anchor: "end",
    },
    { x: 215, y: 290, text: "空きのある inode ページから確保する" },
    {
      x: 40,
      y: 448,
      text: "空きのある inode ページが無ければ、frag ページを 1 つ確保して inode ページにし、空きのある inode ページのリストに入れる",
    },
    { x: 40, y: 472, text: "inode ページは、どの segment にも属さない" },
    { x: 40, y: 510, text: "作った後の B+Tree", isStrong: true },
    { x: 60, y: 572, text: "ページヘッダーに、2 つの segment header を置く" },
    { x: 578, y: 595, text: "inode のページ番号と位置", anchor: "middle" },
    { x: 578, y: 660, text: "inode のページ番号と位置", anchor: "middle" },
    { x: 40, y: 740, text: "B+Tree は、ルートページの segment header から、自分の 2 つの inode をたどる" },
  ],
};
