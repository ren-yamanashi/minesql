import type { Figure } from "../figure";

const STRIP = { y: 210, height: 90 };
const FIELD = { y: 450, height: 80 };

/** One log block: its header, its data and its checksum, and the fields of the header below. */
export const blockFigure: Figure = {
  label: "ログブロックの中",
  boxes: [
    { x: 40, ...STRIP, width: 170, name: "ヘッダー", lines: ["12 バイト"], kind: "full" },
    { x: 210, ...STRIP, width: 250, lines: ["前の mini-transaction", "の続き"], kind: "full" },
    { x: 460, ...STRIP, width: 250, lines: ["次の mini-transaction"], kind: "full" },
    { x: 710, ...STRIP, width: 200, lines: ["まだ書いていない"], kind: "free" },
    { x: 910, ...STRIP, width: 170, name: "チェックサム", lines: ["4 バイト"], kind: "full" },
    { x: 30, y: 400, width: 980, height: 150, name: "ヘッダーの中", kind: "area" },
    { x: 40, ...FIELD, width: 220, name: "ブロック番号", lines: ["4 バイト"], kind: "full" },
    { x: 260, ...FIELD, width: 220, name: "データの長さ", lines: ["2 バイト"], kind: "full" },
    { x: 480, ...FIELD, width: 300, name: "最初の mini-transaction の位置", lines: ["2 バイト"], kind: "full" },
    { x: 780, ...FIELD, width: 220, name: "エポック番号", lines: ["4 バイト"], kind: "full" },
  ],
  lines: [{ path: "M125 300 V400", isPlain: true, isDashed: true }, { path: "M630 450 L463 303" }],
  texts: [{ x: 560, y: 196, text: "データ部 496 バイト", anchor: "middle", isStrong: true }],
};
