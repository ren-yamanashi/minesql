import type { Figure } from "../figure";

const STRIP = { y: 340, height: 90 };
const bottom = STRIP.y + STRIP.height;

/** The bytes of the log buffer in the order of the LSN, with the positions that divide them. */
export const bufferFigure: Figure = {
  label: "ログバッファの中と、LSN の位置",
  boxes: [
    { x: 460, y: 150, width: 180, height: 50, name: "mini-transaction A" },
    { x: 660, y: 150, width: 180, height: 50, name: "mini-transaction B" },
    { x: 860, y: 150, width: 180, height: 50, name: "mini-transaction C" },
    { x: 40, y: STRIP.y, width: 200, height: STRIP.height, lines: ["同期が済んだ範囲"], kind: "full" },
    { x: 240, y: STRIP.y, width: 200, height: STRIP.height, lines: ["書き込みが済んだ範囲"], kind: "full" },
    { x: 440, y: STRIP.y, width: 220, height: STRIP.height, lines: ["コピーし終えた"], kind: "full" },
    { x: 660, y: STRIP.y, width: 180, height: STRIP.height, lines: ["コピーしている途中"], kind: "free" },
    { x: 840, y: STRIP.y, width: 220, height: STRIP.height, lines: ["コピーし終えた"], kind: "full" },
    { x: 440, y: 560, width: 220, height: 60, name: "書き込みのスレッド" },
    { x: 860, y: 620, width: 220, height: 90, name: "LSN", lines: ["バイトの位置の数え方"], opens: "lsn" },
  ],
  lines: [
    { path: "M550 200 V337" },
    { path: "M750 200 V337", isDashed: true },
    { path: "M950 200 V337" },
    { path: `M240 300 V${bottom}`, isPlain: true },
    { path: `M440 300 V${bottom}`, isPlain: true },
    { path: `M660 ${bottom} V480`, isPlain: true },
    { path: `M440 ${bottom} V480`, isPlain: true },
    { path: "M440 470 H657" },
    { path: "M550 470 V557", isPlain: true },
    { path: "M40 520 H300" },
  ],
  texts: [
    { x: 240, y: 288, text: "同期が済んだ LSN", anchor: "middle", isStrong: true },
    { x: 430, y: 288, text: "書き込みが済んだ LSN", anchor: "middle", isStrong: true },
    { x: 560, y: 270, text: "コピーし終えた" },
    { x: 760, y: 270, text: "コピーしている" },
    { x: 960, y: 270, text: "コピーし終えた" },
    { x: 672, y: 462, text: "隙間なくコピーし終えた位置", isStrong: true },
    { x: 672, y: 484, text: "C はコピーし終えたが、B の後ろにあるのでまだ書けない" },
    { x: 560, y: 520, text: "この範囲を、次にファイルへ書く" },
    { x: 40, y: 510, text: "LSN が大きくなる向き" },
  ],
};
