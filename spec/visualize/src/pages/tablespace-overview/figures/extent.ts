import type { Figure, FigureBox } from "../../redo-overview/figure";

const SIDE = 26;
const PER_ROW = 16;
const PAGES = 64;
const USED = 23;

const pages: FigureBox[] = Array.from({ length: PAGES }, (_, at) => ({
  x: 50 + (at % PER_ROW) * SIDE,
  y: 126 + Math.floor(at / PER_ROW) * SIDE,
  width: SIDE,
  height: SIDE,
  kind: at < USED ? "full" : "free",
}));

const STATE = { y: 420, width: 180, height: 80 };

/** The pages of one extent beside what describes them, and the lists that the extent moves between below. */
export const extentFigure: Figure = {
  label: "extent のページと extent 記述子、extent の状態の移り変わり",
  boxes: [
    { x: 40, y: 90, width: 436, height: 150, name: "extent のページ", kind: "area" },
    ...pages,
    {
      x: 640,
      y: 90,
      width: 400,
      height: 150,
      name: "extent 記述子",
      lines: ["状態", "専有する segment の ID", "リストの前後の extent 記述子", "ページごとの、空きかどうか"],
      opens: "descriptor",
    },
    { x: 40, ...STATE, name: "未初期化", lines: ["フリーリミットより先"], kind: "outside" },
    { x: 320, ...STATE, name: "FREE リスト", lines: ["全ページが空き"] },
    { x: 610, ...STATE, name: "FREE_FRAG リスト", lines: ["一部が使用中"] },
    { x: 900, ...STATE, name: "FULL_FRAG リスト", lines: ["全ページが使用中"] },
    { x: 320, y: 620, width: 180, height: 80, name: "segment が専有" },
    { x: 610, y: 620, width: 180, height: 80, name: "segment に貸し出し" },
  ],
  lines: [
    { path: "M640 214 H479" },
    { path: "M220 460 H317" },
    { path: "M500 445 H607" },
    { path: "M610 480 H503" },
    { path: "M790 445 H897" },
    { path: "M900 480 H793" },
    { path: "M390 500 V617" },
    { path: "M430 620 V503" },
    { path: "M680 500 V617" },
    { path: "M720 620 V503" },
  ],
  texts: [
    { x: 560, y: 202, text: "空きかどうか", anchor: "middle" },
    { x: 40, y: 264, text: "64 ページ (1 MiB)。塗ったマスは使用中のページ" },
    { x: 40, y: 380, text: "extent の状態と、入るリスト", isStrong: true },
    { x: 268, y: 450, text: "初期化する", anchor: "middle" },
    { x: 555, y: 435, text: "1 ページ使う", anchor: "middle" },
    { x: 555, y: 500, text: "全ページが空く", anchor: "middle" },
    { x: 845, y: 435, text: "全ページを使う", anchor: "middle" },
    { x: 845, y: 500, text: "1 ページ空く", anchor: "middle" },
    { x: 380, y: 565, text: "専有する", anchor: "end" },
    { x: 440, y: 565, text: "全ページが空く" },
    { x: 670, y: 565, text: "貸し出す", anchor: "end" },
    { x: 730, y: 565, text: "返却する" },
    { x: 810, y: 655, text: "記述子ページを含む" },
    { x: 810, y: 675, text: "extent だけを貸し出す" },
  ],
};
