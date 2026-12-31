import type { Figure } from "../../redo-overview/figure";

const END = { x: 520, width: 220, height: 64 };
const LISTED = { x: 860, width: 200, height: 56 };

/** Where each undo log goes at the end of its transaction, with the History List on the right. */
export const endFigure: Figure = {
  label: "トランザクションが終わったときの、undo ログの行き先",
  boxes: [
    { x: 40, y: 120, width: 330, height: 64, lines: ["1 ページに収まり、", "使用量がページの 3/4 未満か"] },
    { x: 40, y: 280, width: 330, height: 64, lines: ["挿入 undo ログか"] },
    { ...END, y: 120, name: "取っておく", lines: ["次のトランザクションが使う"] },
    { ...END, y: 280, name: "解放する", lines: ["undo スロットを空きに戻す"] },
    { ...END, y: 440, name: "パージを待つ", lines: ["undo スロットを空きに戻す"] },
    { x: 840, y: 100, width: 240, height: 404, name: "History List", kind: "area" },
    { ...LISTED, y: 136, lines: ["今コミットした", "更新 undo ログ"], kind: "full" },
    { ...LISTED, y: 256, lines: ["トランザクション番号 105"], kind: "full" },
    { ...LISTED, y: 376, lines: ["トランザクション番号 102"], kind: "full" },
  ],
  lines: [
    { path: "M370 152 H517" },
    { path: "M205 184 V277" },
    { path: "M370 312 H517" },
    { path: "M205 344 V472 H517" },
    { path: "M740 152 H857" },
    { path: "M740 472 H800 V176 H857" },
    { path: "M960 192 V253" },
    { path: "M960 312 V373" },
  ],
  texts: [
    { x: 440, y: 143, text: "はい", anchor: "middle" },
    { x: 217, y: 235, text: "いいえ" },
    { x: 440, y: 303, text: "はい", anchor: "middle" },
    { x: 217, y: 412, text: "いいえ" },
    { x: 790, y: 143, text: "更新なら", anchor: "middle" },
    { x: 972, y: 228, text: "新しい順" },
    { x: 840, y: 530, text: "undo ログヘッダーどうしをつなぐ" },
    {
      x: 40,
      y: 590,
      text: "更新 undo ログは、取っておくときも、パージを待つときも、History List の先頭に入る",
      isStrong: true,
    },
    { x: 40, y: 620, text: "トランザクション番号は、コミットの直前に取るので、コミットの順を表す" },
    {
      x: 40,
      y: 642,
      text: "挿入した行の古いバージョンを見る Read View は無いので、挿入 undo ログはパージを待たずに解放できる",
    },
  ],
};
