import type { Figure, FigureBox } from "../../redo-overview/figure";

const fileAt = (y: number, file: string): FigureBox[] => [
  { x: 40, y, width: 260, height: 212, name: "undo テーブルスペース", lines: [file], kind: "area" },
  ...["1", "2", "…", "128"].map((number, at) => ({
    x: 60,
    y: y + 60 + at * 34,
    width: 220,
    height: 34,
    lines: [number === "…" ? number : `ロールバックセグメント ${number}`],
  })),
];

const SLOT = { y: 168, width: 100, height: 48 };

/** The header of one rollback segment, with the undo logs that its slots and its History List lead to. */
export const segmentFigure: Figure = {
  label: "ロールバックセグメントのヘッダーと、そこからたどる undo ログ",
  boxes: [
    ...fileAt(100, "undo_001"),
    ...fileAt(340, "undo_002"),
    { x: 420, y: 100, width: 660, height: 230, name: "ヘッダー", kind: "area" },
    { x: 440, y: 134, width: 520, height: 94, name: "undo スロット", kind: "area" },
    ...["1", "2", "3", "…", "1024"].map((number, at) => ({
      ...SLOT,
      x: 450 + at * SLOT.width,
      lines: at < 2 ? [number] : number === "…" ? [number] : [`${number} (空き)`],
      kind: at < 2 ? ("full" as const) : ("free" as const),
    })),
    { x: 820, y: 252, width: 240, height: 56, name: "History List の base node" },
    { x: 415, y: 430, width: 170, height: 56, name: "挿入 undo ログ" },
    { x: 595, y: 430, width: 170, height: 56, name: "更新 undo ログ" },
    { x: 820, y: 430, width: 240, height: 56, lines: ["最後にコミットした更新 undo ログ"] },
    { x: 820, y: 540, width: 240, height: 56, lines: ["その前にコミットした", "更新 undo ログ"] },
  ],
  lines: [
    { path: "M280 177 H417" },
    { path: "M500 216 V427" },
    { path: "M620 216 V427" },
    { path: "M940 308 V427" },
    { path: "M940 486 V537" },
  ],
  texts: [
    { x: 632, y: 380, text: "先頭ページを指す" },
    { x: 415, y: 516, text: "1 つのトランザクションは、2 つまで使う" },
    { x: 952, y: 380, text: "先頭" },
    { x: 952, y: 517, text: "前後につなぐ" },
    {
      x: 40,
      y: 680,
      text: "トランザクションが読み書きになるときに、ロールバックセグメントを順番に選んで割り当てる",
      isStrong: true,
    },
  ],
};
