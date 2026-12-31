import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 30;
const GAP = 4;

type Table = {
  x: number;
  y: number;
  widths: readonly number[];
  /** The first row and the first cell of every row are the headings. */
  rows: readonly (readonly string[])[];
  kindOf?: (cell: string) => FigureBox["kind"];
};

const tableOf = ({ x, y, widths, rows, kindOf }: Table): FigureBox[] =>
  rows.flatMap((cells, row) =>
    cells.map((cell, column): FigureBox => ({
      x: x + widths.slice(0, column).reduce((sum, width) => sum + width + GAP, 0),
      y: y + row * (HEIGHT + GAP),
      width: widths[column],
      height: HEIGHT,
      lines: [cell],
      kind: row === 0 || column === 0 ? "outside" : kindOf?.(cell),
    })),
  );

const STATEMENTS = [
  ["ステートメント", "REPEATABLE READ", "READ COMMITTED"],
  ["SELECT", "取らない", "取らない"],
  ["SELECT ... FOR SHARE", "読んだレコードに S のネクストキーロック", "読んだレコードに S のレコードロック"],
  ["SELECT ... FOR UPDATE", "読んだレコードに X のネクストキーロック", "読んだレコードに X のレコードロック"],
  ["UPDATE / DELETE の探索", "読んだレコードに X のネクストキーロック", "読んだレコードに X のレコードロック"],
  ["INSERT", "次のレコードとの衝突を見て、待つときだけ挿入意図ロック", "同じ"],
  ["一意なインデックスの重複の検査", "一致したレコードに S のロック", "同じ"],
  ["外部キーの検査", "検査する相手のレコードに S のロック", "検査する相手のレコードに S のレコードロック"],
];

const MODES = [
  ["要求 \\ 保持", "S", "X"],
  ["S", "両立する", "衝突する"],
  ["X", "衝突する", "衝突する"],
];

const KINDS = [
  ["要求 \\ 保持", "レコードロック", "ギャップロック", "ネクストキーロック", "挿入意図ロック"],
  ["レコードロック", "待つ", "待たない", "待つ", "待たない"],
  ["ギャップロック", "待たない", "待たない", "待たない", "待たない"],
  ["ネクストキーロック", "待つ", "待たない", "待つ", "待たない"],
  ["挿入意図ロック", "待たない", "待つ", "待つ", "待たない"],
];

const kindOfAnswer = (cell: string): FigureBox["kind"] => (["衝突する", "待つ"].includes(cell) ? "full" : "free");

const OPENING = { x: 1010, width: 220, height: 48 };

/** Which row locks a statement takes, over which row locks a request waits for. */
export const wholeFigure: Figure = {
  label: "ステートメントが取る行ロックと、行ロックどうしが両立するか",
  boxes: [
    ...tableOf({ x: 10, y: 36, widths: [230, 390, 332], rows: STATEMENTS }),
    ...tableOf({ x: 10, y: 448, widths: [92, 80, 80], rows: MODES, kindOf: kindOfAnswer }),
    ...tableOf({ x: 310, y: 448, widths: [140, 126, 126, 126, 126], rows: KINDS, kindOf: kindOfAnswer }),
    { ...OPENING, y: 36, name: "ステートメントが取るロック", opens: "statements" },
    { ...OPENING, y: 448, name: "行ロックの種類", opens: "kinds" },
    { ...OPENING, y: 550, name: "要求がたどる先", opens: "path" },
  ],
  // From the modes that conflict to the kinds, which are looked up only then
  lines: [{ path: "M200 432 H303" }],
  texts: [
    { x: 10, y: 24, text: "どのステートメントが、どの行ロックを取るか", isStrong: true },
    { x: 1120, y: 102, text: "例で見る", anchor: "middle" },
    {
      x: 10,
      y: 328,
      text: "種類の選び方には例外がある (e.g. 一意なキーの等値検索、範囲の終わりを越えたレコード、上端レコード)",
    },
    { x: 10, y: 348, text: "変更・挿入したレコードは、どのステートメントでも暗黙のロックで守る" },
    { x: 10, y: 368, text: "READ COMMITTED では、WHERE に合わないレコードの行ロックをその場で解放する" },
    { x: 10, y: 412, text: "行ロックどうしが両立するか", isStrong: true },
    { x: 10, y: 436, text: "モード (S は共有、X は排他)" },
    { x: 310, y: 436, text: "他のトランザクションの行ロックとモードが衝突するとき、待つかは種類で決まる" },
    { x: 10, y: 570, text: "同じトランザクションの行ロック" },
    { x: 10, y: 590, text: "どうしは、モードによらず衝突しない" },
    { x: 310, y: 636, text: "上端レコードへの要求は、挿入意図ロックでなければ何も待たない" },
    { x: 1120, y: 514, text: "守る範囲を例で見る", anchor: "middle" },
    { x: 1120, y: 616, text: "待つ場所と、付与する仕組み", anchor: "middle" },
  ],
};
