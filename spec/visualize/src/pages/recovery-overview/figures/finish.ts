import type { Figure } from "../../redo-overview/figure";

const HEIGHT = 60;

/** What starts after what at the end of a startup, with the time from left to right and a row for each thread. */
export const finishFigure: Figure = {
  label: "起動の終わりに、スレッドが動き始める順序",
  boxes: [
    { x: 230, y: 200, width: 200, height: HEIGHT, name: "ディクショナリのリカバリ" },
    { x: 470, y: 200, width: 150, height: HEIGHT, name: "DDL ログの再生" },
    { x: 650, y: 200, width: 200, height: HEIGHT, lines: ["メタデータロックを", "取り終えるのを待つ"], kind: "free" },
    { x: 890, y: 200, width: 190, height: HEIGHT, lines: ["パージを始める"] },
    {
      x: 650,
      y: 330,
      width: 200,
      height: HEIGHT,
      lines: ["戻すテーブルごとに共有の", "メタデータロックを取る"],
      kind: "full",
    },
    { x: 890, y: 330, width: 190, height: HEIGHT, lines: ["トランザクションを戻す"], kind: "full" },
    {
      x: 890,
      y: 440,
      width: 190,
      height: HEIGHT,
      lines: ["History List の残って", "いた位置から続ける"],
      kind: "full",
    },
    { x: 650, y: 550, width: 430, height: HEIGHT, lines: ["ページを読み戻す"], kind: "full" },
    { x: 470, y: 660, width: 610, height: HEIGHT, lines: ["チェックポイントを書いてよい"], kind: "full" },
  ],
  lines: [
    { path: "M230 160 H1080" },
    { path: "M430 230 H467" },
    { path: "M620 230 H647" },
    { path: "M850 230 H887" },
    { path: "M570 260 V360 H647" },
    { path: "M750 330 V263" },
    { path: "M850 360 H887" },
    { path: "M1080 230 H1100 V470 H1083" },
    { path: "M520 260 V580 H647" },
    { path: "M330 260 V690 H467" },
  ],
  texts: [
    { x: 40, y: 164, text: "時間の向き" },
    { x: 40, y: 235, text: "起動の手順のスレッド", isStrong: true },
    { x: 40, y: 355, text: "バックグラウンドでの", isStrong: true },
    { x: 40, y: 375, text: "ロールバックのスレッド", isStrong: true },
    { x: 40, y: 475, text: "パージのスレッド", isStrong: true },
    { x: 40, y: 585, text: "バッファプールの読み戻し", isStrong: true },
    { x: 40, y: 695, text: "定期的なチェックポイント", isStrong: true },
    { x: 762, y: 300, text: "取り終えた" },
    { x: 580, y: 352, text: "始める" },
    { x: 530, y: 572, text: "始める" },
    { x: 340, y: 682, text: "許す" },
  ],
};
