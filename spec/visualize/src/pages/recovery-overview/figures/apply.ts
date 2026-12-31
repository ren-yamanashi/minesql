import type { Figure, FigureBox } from "../../redo-overview/figure";

const STRIP = { y: 190, height: 48 };
const bottom = STRIP.y + STRIP.height;
const CHECKPOINT = 200;

/** A record of the strip: the page it changes and its start LSN. */
const recordAt = (x: number, width: number, page: number, lsn: number, kind: FigureBox["kind"] = "full") => ({
  x,
  ...STRIP,
  width,
  lines: [`ページ ${page}`, `LSN ${lsn}`],
  kind,
});

const separatorAt = (x: number): FigureBox => ({ x, ...STRIP, width: 85, lines: ["区切り"], kind: "outside" });

const pages = [
  { x: 60, space: 1, page: 4, lsns: [9300, 9350], pageLsn: 9250, result: "9300 と 9350 を適用する" },
  { x: 410, space: 1, page: 7, lsns: [9320, 9370], pageLsn: 9350, result: "9320 は適用せず、9370 を適用する" },
  { x: 760, space: 2, page: 9, lsns: [9390], pageLsn: 9240, result: "9390 を適用する" },
];
const WIDTH = 300;

/** The pages of the picture are those of two tablespaces, each of which is opened before its pages are applied to. */
const spaces: FigureBox[] = [
  { x: 46, y: 504, width: 678, height: 146, lines: ["テーブルスペース 1"], kind: "area" },
  { x: 746, y: 504, width: 328, height: 146, lines: ["テーブルスペース 2"], kind: "area" },
];

/** The records after the checkpoint, gathered by page, and which of them each page still needs. */
export const applyFigure: Figure = {
  label: "redo ログレコードをページごとに集めて、ページに適用するまで",
  boxes: [
    { x: 40, ...STRIP, width: CHECKPOINT - 40, lines: ["読まない"], kind: "free" },
    recordAt(200, 85, 4, 9300),
    recordAt(285, 85, 7, 9320),
    separatorAt(370),
    recordAt(455, 100, 4, 9350),
    recordAt(555, 85, 7, 9370),
    recordAt(640, 85, 9, 9390),
    separatorAt(725),
    recordAt(810, 85, 9, 9420, "free"),
    recordAt(895, 85, 4, 9440, "free"),
    { x: 980, ...STRIP, width: 100, lines: ["redo ログの", "終わり"], kind: "outside" },
    { x: 40, y: 326, width: 1040, height: 120, name: "redo ログレコードのハッシュ", kind: "area" },
    ...spaces,
    ...pages.flatMap(({ x, space, page, lsns, pageLsn }): FigureBox[] => [
      {
        x,
        y: 366,
        width: WIDTH,
        height: 60,
        lines: [`テーブルスペース ${space} のページ ${page}`, `開始 LSN ${lsns.join("、")}`],
        kind: "full",
      },
      { x, y: 540, width: WIDTH, height: 60, lines: [`ページ ${page}`, `Page LSN ${pageLsn}`] },
    ]),
  ],
  lines: [
    { path: `M${CHECKPOINT} 154 V${STRIP.y - 3}` },
    { path: `M${CHECKPOINT} ${bottom + 10} H806`, isPlain: true },
    { path: `M600 ${bottom + 10} V323` },
    ...pages.map(({ x }) => ({ path: `M${x + WIDTH / 2} 426 V537` })),
  ],
  texts: [
    { x: CHECKPOINT + 4, y: 148, text: "チェックポイントの LSN", anchor: "end", isStrong: true },
    ...["A", "B", "C", "D"].map((name, at) => ({
      x: [327, 505, 682, 895][at],
      y: 180,
      text: `mini-transaction ${name}`,
      anchor: "middle" as const,
    })),
    { x: 215, y: 272, text: "B は redo ログレコードが 1 つなので、区切りが無い" },
    { x: 820, y: 262, text: "D は区切りまで読めないので、" },
    { x: 820, y: 282, text: "適用しない" },
    { x: 612, y: 308, text: "ページごとに集める" },
    { x: 222, y: 490, text: "開始 LSN が Page LSN 以上なら適用する" },
    ...pages.map(({ x, result }) => ({ x: x + WIDTH / 2, y: 624, text: result, anchor: "middle" as const })),
    {
      x: 40,
      y: 680,
      text: "適用は、テーブルスペースごとに開いて、ページごとに行う。開くたびに、そのページをダブルライトファイルのコピーと比べる",
    },
    {
      x: 40,
      y: 704,
      text: "適用したページは、ダーティーページとしてフラッシュリストに入る。適用を終えた後に、ダーティーページをすべて書き出す",
    },
    { x: 40, y: 728, text: "redo ログの書き込みは、C の終わりの位置から再開する" },
  ],
};
