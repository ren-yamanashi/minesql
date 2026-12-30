import type { Figure, FigureBox } from "../../redo-overview/figure";

const WIDTH = 230;
const HEIGHT = 64;
const xOf = (at: number): number => 60 + at * 260;

const lock = (at: number, y: number, name: string, line: string, kind: "full" | "free"): FigureBox => ({
  x: xOf(at),
  y,
  width: WIDTH,
  height: HEIGHT,
  name,
  lines: [line],
  kind,
});

/** The queue of one record before a commit, the order in which the grants are tried, and the queue after it. */
export const queueFigure: Figure = {
  label: "T1 がコミットした後に、待っているロックを重みの大きい順に付与する様子",
  boxes: [
    lock(0, 140, "T1 の X", "付与済み", "full"),
    lock(1, 140, "T2 の S", "T1 を待つ、重み 1", "free"),
    lock(2, 140, "T3 の X", "T1 を待つ、重み 5", "free"),
    lock(3, 140, "T4 の S", "T1 を待つ、重み 3", "free"),
    { x: 60, y: 320, width: 230, height: HEIGHT, lines: ["1. T3 (重み 5)", "衝突しないので付与する"], kind: "full" },
    { x: 420, y: 320, width: 260, height: HEIGHT, lines: ["2. T4 (重み 3)", "T3 と衝突し、T3 を待つ"], kind: "free" },
    { x: 810, y: 320, width: 260, height: HEIGHT, lines: ["3. T2 (重み 1)", "T3 と衝突し、T3 を待つ"], kind: "free" },
    lock(0, 520, "T3 の X", "付与済み", "full"),
    lock(1, 520, "T2 の S", "T3 を待つ", "free"),
    lock(2, 520, "T4 の S", "T3 を待つ", "free"),
  ],
  lines: [
    ...[0, 1, 2].map((at) => ({ path: `M${xOf(at) + WIDTH} 172 H${xOf(at + 1)}`, isPlain: true })),
    { path: "M290 352 H417" },
    { path: "M680 352 H807" },
    ...[0, 1].map((at) => ({ path: `M${xOf(at) + WIDTH} 552 H${xOf(at + 1)}`, isPlain: true })),
    { path: "M60 352 H30 V552 H57" },
  ],
  texts: [
    { x: 60, y: 100, text: "コミットの前の、レコード r の待機キュー", isStrong: true },
    { x: 60, y: 124, text: "付与済みのロックの後ろに、待っているロックが、待ち始めた順に並ぶ" },
    { x: 60, y: 266, text: "T1 がコミットして、行ロックを解放する", isStrong: true },
    { x: 60, y: 290, text: "T1 を待っていたロックを重みの大きい順に取り出し、付与済みのロックとだけ比べる" },
    { x: 42, y: 440, text: "待機キューの先頭へ移す" },
    { x: 60, y: 496, text: "コミットの後の待機キュー", isStrong: true },
    { x: 60, y: 650, text: "T3 は、別のレコードで 4 つのトランザクションを待たせているので、重みが大きい" },
    {
      x: 60,
      y: 676,
      text: "多くのトランザクションを待たせている T3 を先に進めると、待ちの総量が減る",
    },
  ],
};
