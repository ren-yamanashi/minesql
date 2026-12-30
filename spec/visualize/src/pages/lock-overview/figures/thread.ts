import type { Figure, FigureBox } from "../../redo-overview/figure";

const STEP = { x: 400, width: 320, height: 76 };
const RESULT = { x: 850, width: 230, height: 56, kind: "outside" as const };

const cause = (y: number, lines: string[]): FigureBox => ({ x: 40, y, width: 250, height: 56, lines, kind: "outside" });

/** What the thread does in one round, from the top, with what wakes it on the left and what it leaves on the right. */
export const threadFigure: Figure = {
  label: "バックグラウンドスレッドが 1 周ですること",
  boxes: [
    cause(120, ["前の周から 1 秒たつ"]),
    cause(196, ["新しい待ちの関係ができる"]),
    cause(272, ["付与で待ちの相手が変わる"]),
    { ...STEP, y: 134, name: "待ちスロット", lines: ["上限の 50 秒を越えた待ちを探す"] },
    { ...STEP, y: 274, name: "スナップショット", lines: ["待っているトランザクションを集める"] },
    { ...STEP, y: 414, name: "デッドロックの検出", lines: ["待ちの輪を探す"], opens: "deadlock" },
    { ...STEP, y: 554, name: "重み", lines: ["待ちの相手へ、順に足し上げる"], opens: "weight" },
    { ...RESULT, y: 144, lines: ["待ちを打ち切る"] },
    { ...RESULT, y: 424, lines: ["犠牲者に戻す印を付ける"] },
    { ...RESULT, y: 564, lines: ["公開して、付与で使う"] },
  ],
  lines: [
    { path: "M290 148 H397" },
    { path: "M290 224 H345", isPlain: true },
    { path: "M290 300 H345 V148", isPlain: true },
    { path: "M560 210 V271" },
    { path: "M560 350 V411" },
    { path: "M560 490 V551" },
    { path: "M720 172 H847" },
    { path: "M720 452 H847" },
    { path: "M720 592 H847" },
  ],
  texts: [
    { x: 40, y: 100, text: "1 周を始めるきっかけ", isStrong: true },
    { x: 400, y: 100, text: "1 周ですること", isStrong: true },
    { x: 783, y: 163, text: "あれば", anchor: "middle" },
    { x: 783, y: 443, text: "あれば", anchor: "middle" },
    {
      x: 40,
      y: 694,
      text: "待ちスロットは、前に確かめてから 1 秒以上たっているときだけ見る。残りの 3 つは、どの周でもする",
    },
    { x: 40, y: 720, text: "ロックを要求するスレッドは、待ちの関係を辿らない。辿るのは、このスレッドだけになる" },
  ],
};
