import type { Figure, FigureBox } from "../../redo-overview/figure";

const NODE = { width: 110, height: 60 };
const node = (x: number, y: number, lines: string[], kind: FigureBox["kind"]): FigureBox => ({
  ...NODE,
  x,
  y,
  lines,
  kind,
});

/** The walk over who waits for whom, how the cycle is made sure of, and which transaction of it is rolled back. */
export const deadlockFigure: Figure = {
  label: "待ちのグラフの輪を見つけ、犠牲者を選ぶ様子",
  boxes: [
    node(80, 154, ["A", "色 1"], "full"),
    node(300, 154, ["B", "色 1"], "full"),
    node(300, 314, ["C", "色 1"], "full"),
    node(80, 314, ["D", "色 2"], "free"),
    { x: 40, y: 524, width: 460, height: 50, lines: ["それぞれが、スナップショットのときの待ちスロットにまだいる"] },
    { x: 40, y: 594, width: 460, height: 50, lines: ["それぞれが、まだロックを待っている"] },
    node(620, 154, ["A", "和 10"], undefined),
    node(790, 154, ["B", "和 3"], undefined),
    { ...NODE, x: 960, y: 154, name: "犠牲者", lines: ["C (和 3)"], kind: "full" },
    node(620, 404, ["D", "重み 1"], undefined),
    node(790, 404, ["A", "重み 2"], undefined),
    node(960, 404, ["B", "重み 3"], undefined),
    { ...NODE, x: 960, y: 524, lines: ["C", "重み 0"], kind: "free" },
  ],
  lines: [
    { path: "M190 184 H297" },
    { path: "M355 214 V311" },
    { path: "M300 334 L193 216" },
    { path: "M100 314 V217" },
    { path: "M730 184 H787" },
    { path: "M900 184 H957" },
    { path: "M730 434 H787" },
    { path: "M900 434 H957" },
    { path: "M1015 464 V521", isDashed: true },
  ],
  texts: [
    { x: 40, y: 100, text: "1. 輪を探す", isStrong: true },
    { x: 40, y: 126, text: "矢印は、待ちの相手を指す" },
    { x: 40, y: 410, text: "A から辿ると、色 1 の A に戻るので、輪の候補になる" },
    { x: 40, y: 436, text: "D から辿ると、前の色の A に達するので、輪ではない" },
    { x: 40, y: 490, text: "2. 候補を確かめる", isStrong: true },
    { x: 40, y: 510, text: "どちらかが違えば、誤検出として何もしない" },
    { x: 600, y: 100, text: "3. 和が最も小さい犠牲者を選ぶ", isStrong: true },
    { x: 600, y: 126, text: "和は、戻していない undo ログレコードの数と、行ロックの数" },
    { x: 600, y: 254, text: "最後に待ち始めた C の、待ちの相手の A を先頭に並べる" },
    { x: 600, y: 280, text: "B と C は和が同じなので、後ろの C を選ぶ" },
    { x: 600, y: 306, text: "C は、トランザクション全体を戻す" },
    { x: 600, y: 360, text: "4. 残りの重みを足し上げ直す", isStrong: true },
    { x: 600, y: 386, text: "犠牲者を 0 とし、その次の A から順に足す" },
    { x: 600, y: 624, text: "重み (A) = 1 + 重み (D) = 2" },
    { x: 600, y: 650, text: "重み (B) = 1 + 重み (A) = 3" },
  ],
};
