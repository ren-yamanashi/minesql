import type { Figure, FigureBox } from "../../redo-overview/figure";

const CELL = { width: 110, height: 60 };
const xOf = (at: number): number => 60 + at * 126;

const cell = (at: number, y: number, value: number, use: string, kind?: FigureBox["kind"]): FigureBox => ({
  ...CELL,
  x: xOf(at),
  y,
  lines: [String(value), use],
  kind,
});

const used = ["ID", "ID", "番号", "ID", "番号", "ID"];
const FIRST = 253;
const WRITTEN = 256;
const NEXT = FIRST + used.length;
/** The counter after the value that made it go to the page. */
const ON_PAGE = WRITTEN + 1;
const RESTARTED = ON_PAGE + 2 * 256;

const page = (x: number, y: number, value: number): FigureBox => ({
  x,
  y,
  width: 270,
  height: 64,
  name: "トランザクションシステムのページ",
  lines: [String(value)],
  kind: "outside",
});

/** The values that the one counter gives out, before a crash and after the startup that follows. */
export const counterFigure: Figure = {
  label: "ID のカウンタが払い出した値と、ページに書く時点、起動時に始まる値",
  boxes: [
    ...used.map((use, at) => cell(at, 150, FIRST + at, use, FIRST + at === WRITTEN ? "full" : undefined)),
    cell(used.length, 150, NEXT, "次の値", "free"),
    page(xOf(3) - 80, 280, ON_PAGE),
    page(xOf(3) - 80, 440, ON_PAGE),
    cell(1, 442, RESTARTED, "次の値", "free"),
    page(xOf(3) - 80, 580, RESTARTED),
  ],
  lines: [
    { path: `M${xOf(3) + 55} 210 V277` },
    { path: `M${xOf(3) + 55} 344 V437` },
    { path: `M${xOf(3) - 80} 472 H${xOf(1) + CELL.width + 3}` },
    { path: `M${xOf(1) + 55} 502 V612 H${xOf(3) - 83}` },
  ],
  texts: [
    { x: 60, y: 100, text: "払い出した値", isStrong: true },
    { x: 60, y: 128, text: "トランザクション ID (ID) と、トランザクション番号 (番号) を、1 つのカウンタから払い出す" },
    { x: xOf(3) + 67, y: 246, text: "払い出した値が 256 の倍数なので、カウンタの値を専用の mini-transaction で書く" },
    { x: xOf(3) + 67, y: 268, text: "256 ごとに書くのは、払い出すたびのページの書き込みを避けるため" },
    { x: xOf(3) + 67, y: 396, text: "クラッシュの後も、ページに残る" },
    { x: 60, y: 416, text: "起動時", isStrong: true },
    { x: 260, y: 428, text: "2 × 256 を足す" },
    { x: 253, y: 548, text: "払い出しを始める前に、書き戻す" },
    {
      x: 60,
      y: 690,
      text: `クラッシュの前に払い出した ${WRITTEN + 1} と ${NEXT - 1} は、ページに書いていない。${RESTARTED} から始めるので、どちらも払い出し直さない`,
    },
    {
      x: 60,
      y: 716,
      text: "ID と番号は、別々のスレッドが並行して払い出せるので、足す量を 256 の 2 倍にする",
    },
    { x: 60, y: 742, text: "書き戻すのは、クラッシュと起動を繰り返しても、払い出す値が重ならないようにするため" },
  ],
};
