import type { Figure, FigureBox } from "../../redo-overview/figure";

const LOG = { y: 140, width: 220, height: 64 };
const RESULT = { y: 290, width: 220, height: 64 };
const COLUMNS = [40, 300, 560, 820];

const logs: Pick<FigureBox, "lines" | "kind">[] = [
  { lines: ["トランザクション番号 102", "状態は「パージを待つ」"], kind: "full" },
  { lines: ["トランザクション番号 103", "取っておいた undo ログ"], kind: "full" },
  { lines: ["トランザクション番号 105"], kind: "full" },
  { lines: ["トランザクション番号 108"], kind: "full" },
];
const results = [
  ["外して、segment ごと解放する"],
  ["外すだけにする"],
  ["外さずに、", "処理の済んだページを空ける"],
  ["ここで止める"],
];
const PAGE = { y: 480, width: 240, height: 64 };

/** The undo logs of one History List from the oldest, against the position that the purge has reached. */
export const historyFigure: Figure = {
  label: "パージが処理を済ませた位置と、History List から外す undo ログ",
  boxes: [
    ...COLUMNS.map((x, at) => ({ ...LOG, x, ...logs[at] })),
    ...COLUMNS.map((x, at) => ({ ...RESULT, x, lines: results[at] })),
    { x: 40, y: 440, width: 840, height: 124, name: "undo ログ", kind: "area" },
    { ...PAGE, x: 60, name: "先頭ページ", lines: ["undo ログレコードの番号 0〜2"] },
    { ...PAGE, x: 340, lines: ["次のページ", "undo ログレコードの番号 3〜4"] },
    { ...PAGE, x: 620, lines: ["その次のページ", "undo ログレコードの番号 5〜7"], kind: "full" },
  ],
  lines: [
    ...COLUMNS.slice(1).map((x) => ({ path: `M${x - 40} 172 H${x - 3}` })),
    ...COLUMNS.map((x) => ({ path: `M${x + 110} 204 V${RESULT.y - 3}` })),
  ],
  texts: [
    {
      x: 40,
      y: 104,
      text: "処理を済ませた位置が、トランザクション番号 105 の、undo ログレコードの番号 5 のとき",
      isStrong: true,
    },
    { x: 40, y: 128, text: "古い側" },
    { x: 1040, y: 128, text: "新しい側", anchor: "end" },
    { x: 162, y: 252, text: "位置より小さい" },
    { x: 422, y: 252, text: "位置より小さい" },
    { x: 682, y: 252, text: "位置と等しい" },
    { x: 942, y: 252, text: "位置より大きい" },
    {
      x: 40,
      y: 384,
      text: "解放するのは、ヘッダーがページの最後の undo ログヘッダーでもあるとき。1 つの segment に、複数の undo ログが並ぶことがある",
    },
    { x: 40, y: 426, text: "位置と等しい undo ログ", isStrong: true },
    { x: 180, y: 590, text: "空けて、ページは残す", anchor: "middle" },
    { x: 460, y: 590, text: "解放する", anchor: "middle" },
    { x: 740, y: 590, text: "まだ処理していないので残す", anchor: "middle" },
    {
      x: 40,
      y: 650,
      text: "位置のトランザクション番号は、パージ用の Read View が持つトランザクション番号の下限を超えない",
    },
  ],
};
