import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 40;
const KEYS = [
  { x: 330, width: 110, lines: ["レコード 10"] },
  { x: 450, width: 190, lines: ["ギャップ"], kind: "free" as const },
  { x: 650, width: 110, lines: ["レコード 20"] },
  { x: 770, width: 190, lines: ["ギャップ "], kind: "free" as const },
  { x: 970, width: 110, lines: ["レコード 30"] },
];
const [, , TWENTY, GAP, THIRTY] = KEYS;

const STATEMENTS = ["一意なキーの等値検索", "範囲の走査", "挿入"];
const EXAMPLES = ["キー 20 を読む", "キー 15 から 25 までを読む", "キー 22 を挿入する"];

/** The line of keys at the height, and under it a row for every statement. */
const levelAt = (y: number): FigureBox[] => [
  ...KEYS.map((key): FigureBox => ({ ...key, y, height: HEIGHT })),
  ...STATEMENTS.map((name, at): FigureBox => ({
    x: 30,
    y: rowOf(y, at),
    width: 270,
    height: 56,
    name,
    lines: [EXAMPLES[at]],
  })),
];
const rowOf = (y: number, at: number): number => y + 48 + at * 60;
const band = (y: number, at: number, x: number, width: number, line: string, kind: "full" | "free"): FigureBox => ({
  x,
  y: rowOf(y, at) + 8,
  width,
  height: HEIGHT,
  lines: [line],
  kind,
});

const [REPEATABLE, COMMITTED] = [112, 412];

/** The locks of the same three statements on the same keys, in REPEATABLE READ over READ COMMITTED. */
export const statementsFigure: Figure = {
  label: "同じステートメントが、分離レベルごとに取る行ロック",
  boxes: [
    ...levelAt(REPEATABLE),
    band(REPEATABLE, 0, TWENTY.x, TWENTY.width, "レコードロック", "full"),
    band(REPEATABLE, 1, 450, 310, "ネクストキーロック", "full"),
    band(REPEATABLE, 1, GAP.x, GAP.width, "ギャップロック", "full"),
    band(REPEATABLE, 2, GAP.x, GAP.width, "待つときの挿入意図ロック", "free"),
    ...levelAt(COMMITTED),
    band(COMMITTED, 0, TWENTY.x, TWENTY.width, "レコードロック", "full"),
    band(COMMITTED, 1, TWENTY.x, TWENTY.width, "レコードロック", "full"),
    band(COMMITTED, 1, THIRTY.x, THIRTY.width, "すぐ解放", "free"),
    band(COMMITTED, 2, GAP.x, GAP.width, "待つときの挿入意図ロック", "free"),
  ],
  lines: [],
  texts: [
    { x: 30, y: 102, text: "REPEATABLE READ", isStrong: true },
    {
      x: 30,
      y: 364,
      text: "範囲の走査は、読んだレコードの前のギャップも守るので、同じロック読み取りを繰り返しても行が増えない",
    },
    { x: 30, y: 402, text: "READ COMMITTED", isStrong: true },
    {
      x: 30,
      y: 664,
      text: "レコードロックだけを取るので、読んだ範囲への挿入は止まらない。WHERE に合わないレコード 30 のロックは、すぐに解放する",
    },
    {
      x: 30,
      y: 690,
      text: "どちらの分離レベルでも、挿入は、ギャップを守るほかのトランザクションがいなければ、行ロックを作らない",
    },
    { x: 30, y: 716, text: "挿入したレコードは、暗黙のロックで守られる" },
  ],
};
