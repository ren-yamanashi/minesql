import type { Figure, FigureBox } from "../../redo-overview/figure";

const RECORD = { y: 230, width: 130, height: 60 };
const xOf = (no: number): number => 60 + no * 142;

const records = ["行 10 の変更", "行 20 の変更", "行 10 の変更", "行 30 の変更", "行 40 の変更", "行 50 の変更"];
const statements = [
  { from: 0, to: 1, text: "1 つ目のステートメント" },
  { from: 2, to: 3, text: "2 つ目のステートメント" },
  { from: 4, to: 5, text: "3 つ目のステートメント" },
];

const range = (from: number, y: number, line: string): FigureBox => ({
  x: xOf(from),
  y,
  width: xOf(5) + RECORD.width - xOf(from),
  height: 50,
  lines: [line],
});

/** The undo log records of a transaction by their numbers, and how far each of the two rollbacks goes back. */
export const savepointFigure: Figure = {
  label: "undo ログレコードの番号の並びの上の、ステートメントごとの位置と、戻す範囲",
  boxes: [
    ...statements.map(({ from, to, text }) => ({
      x: xOf(from),
      y: 150,
      width: xOf(to) + RECORD.width - xOf(from),
      height: 44,
      lines: [text],
      kind: "outside" as const,
    })),
    ...records.map((record, no) => ({ ...RECORD, x: xOf(no), lines: [`番号 ${no}`, record], kind: "full" as const })),
    { x: xOf(4) - 80, y: 350, width: 160, height: 56, name: "セーブポイント", lines: ["番号 4"] },
    range(4, 460, "番号 5、4 の順に戻す"),
    range(0, 560, "番号 5 から 0 まで、新しい順に戻す"),
  ],
  lines: [{ path: `M${xOf(4)} 350 V293` }, { path: `M${xOf(4)} 406 V457` }],
  texts: [
    { x: 60, y: 100, text: "1 つのトランザクションの undo ログレコード", isStrong: true },
    { x: 60, y: 126, text: "番号は 0 から、トランザクションの中の undo ログレコードを書いた順に付く" },
    { x: xOf(4) - 92, y: 374, text: "2 つ目のステートメントの終わりに記録した、", anchor: "end" },
    { x: xOf(4) - 92, y: 396, text: "次の undo ログレコードの番号", anchor: "end" },
    { x: xOf(4) - 12, y: 490, text: "ステートメントだけを戻す範囲 (undo ログレコードの番号の下限は 4)", anchor: "end" },
    { x: 60, y: 548, text: "トランザクション全体を戻す範囲 (undo ログレコードの番号の下限は 0)" },
    {
      x: 60,
      y: 660,
      text: "どちらのロールバックも同じ処理で、違うのは、undo ログレコードの番号の下限だけ",
      isStrong: true,
    },
    { x: 60, y: 686, text: "セーブポイントは、ステートメントの開始時点のものだけを持つ" },
  ],
};
