import type { Figure, FigureBox } from "../../redo-overview/figure";

const node = (x: number, y: number, name: string, sum: string, kind?: FigureBox["kind"]): FigureBox => ({
  x,
  y,
  width: 210,
  height: 72,
  lines: [name, sum],
  kind,
});

/** The weights added up along who waits for whom, from the leaves on the left to the transaction on the right. */
export const weightFigure: Figure = {
  label: "重みを、待ちのグラフの葉から順に足し上げる様子",
  boxes: [
    node(40, 164, "T4 (長く待っている)", "初めの重み 4 → 重み 4", "full"),
    node(350, 164, "T2", "1 + 4 → 重み 5"),
    node(350, 304, "T3", "初めの重み 1 → 重み 1"),
    node(660, 234, "T1", "1 + 5 + 1 → 重み 7"),
    { x: 950, y: 240, width: 130, height: 60, lines: ["グラフの外の", "トランザクション"], kind: "outside" },
    { x: 40, y: 484, width: 500, height: 80, lines: ["予約番号 + 2n < 予約の総数 なら", "長く待っている"] },
    {
      x: 580,
      y: 484,
      width: 500,
      height: 80,
      lines: ["初めの重みは、長く待っていれば引き上げ値", "それ以外は 1"],
    },
  ],
  lines: [
    { path: "M250 200 H347" },
    { path: "M560 200 H610 V254 H657" },
    { path: "M560 340 H610 V286 H657" },
    { path: "M870 270 H947", isDashed: true },
  ],
  texts: [
    {
      x: 40,
      y: 100,
      text: "重み (T) = 初めの重み (T) + T を直接待っているトランザクションの重みの合計",
      isStrong: true,
    },
    { x: 40, y: 132, text: "矢印は、待ちの相手を指す。待っているトランザクションは 4 つ (n = 4)" },
    { x: 660, y: 350, text: "破線の先はスナップショットにいないので、辺を引かない" },
    { x: 40, y: 460, text: "長く待っているトランザクションの引き上げ", isStrong: true },
    { x: 40, y: 604, text: "引き上げ値 = min(n, ⌊10^9 / n⌋)。n = 4 では 4" },
    {
      x: 40,
      y: 630,
      text: "予約番号は、待ちスロットに入る直前の予約の総数。待つ間に 2n 以上が待ちに入れば、予約番号 + 2n < 予約の総数 が成り立つ",
    },
    { x: 40, y: 656, text: "引き上げるのは、長く待っているトランザクションが後回しにされ続けないようにするため" },
  ],
};
