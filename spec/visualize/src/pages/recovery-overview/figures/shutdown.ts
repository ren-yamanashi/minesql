import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 52;
const COLUMN = { width: 250, step: 270, left: 290 };
const xOf = (setting: number): number => COLUMN.left + setting * COLUMN.step;

/** A row has what each of the settings 0, 1 and 2 does. The boxes of what is left undone are free. */
type Row = { y: number; name: string; cells: readonly { lines: string[]; isLeft?: boolean }[] };

const STOP_ROLLBACK = { lines: ["途中のものを戻し終えて止める"], isLeft: true };
const WRITE_LSN = { lines: ["今の LSN で書く"] };
const ROLL_BACK_REST = { lines: ["戻しきれなかったものを戻す"], isLeft: true };
const PURGE_REST = { lines: ["History List の残りから続ける"], isLeft: true };

const rows: readonly Row[] = [
  {
    y: 190,
    name: "バックグラウンドでのロールバック",
    cells: [{ lines: ["終わるまで待つ"] }, STOP_ROLLBACK, STOP_ROLLBACK],
  },
  {
    y: 252,
    name: "パージ",
    cells: [
      { lines: ["History List が空になるまで", "パージして止める"] },
      { lines: ["止める"], isLeft: true },
      { lines: ["止める"], isLeft: true },
    ],
  },
  {
    y: 314,
    name: "ダーティーページ",
    cells: [
      { lines: ["ページクリーナーがすべて", "書き出して止まる"] },
      { lines: ["ページクリーナーがすべて", "書き出して止まる"] },
      { lines: ["書き出さない"], isLeft: true },
    ],
  },
  {
    y: 376,
    name: "チェックポイントとフラッシュ LSN",
    cells: [WRITE_LSN, WRITE_LSN, { lines: ["redo ログを書き出すだけ"], isLeft: true }],
  },
  {
    y: 490,
    name: "redo ログの適用",
    cells: [{ lines: ["要らない"] }, { lines: ["要らない"] }, { lines: ["要る"], isLeft: true }],
  },
  {
    y: 552,
    name: "バックグラウンドでのロールバック",
    cells: [{ lines: ["戻すものはない"] }, ROLL_BACK_REST, ROLL_BACK_REST],
  },
  {
    y: 614,
    name: "パージ",
    cells: [{ lines: ["History List は空から始める"] }, PURGE_REST, PURGE_REST],
  },
];

const cells: FigureBox[] = rows.flatMap((row) =>
  row.cells.map(({ lines, isLeft }, setting) => ({
    x: xOf(setting),
    y: row.y,
    width: COLUMN.width,
    height: HEIGHT,
    lines,
    kind: isLeft ? "free" : "full",
  })),
);

/** What each setting of the normal shutdown finishes, and what it leaves to the next startup. */
export const shutdownFigure: Figure = {
  label: "正常終了の設定ごとの、終わり方と次の起動",
  boxes: cells,
  lines: [0, 1, 2].map((setting) => ({ path: `M${xOf(setting) + COLUMN.width / 2} 428 V487` })),
  texts: [
    { x: 40, y: 172, text: "終わり方 (上から順に行う)", isStrong: true },
    { x: 40, y: 464, text: "次の起動", isStrong: true },
    ...["設定 0", "設定 1 (既定)", "設定 2"].map((text, setting) => ({
      x: xOf(setting) + COLUMN.width / 2,
      y: 172,
      text,
      anchor: "middle" as const,
      isStrong: true,
    })),
    ...rows.map(({ y, name }) => ({ x: 40, y: y + 31, text: name })),
    {
      x: 40,
      y: 706,
      text: "ロールバックの次に、統計のバックグラウンドスレッドを止め、マスタースレッドがディクショナリを使う処理を終えるのを待つ",
    },
  ],
};
