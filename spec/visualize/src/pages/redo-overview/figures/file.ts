import type { Figure, FigureBox } from "../figure";

const HEADER_BLOCK = { y: 340, width: 150, height: 130 };
const LOG_BLOCK = { y: 340, width: 130, height: 130 };

const headerAt = (at: number, lines: string[], kind: FigureBox["kind"] = "full"): FigureBox => ({
  x: 40 + at * HEADER_BLOCK.width,
  ...HEADER_BLOCK,
  lines: [`ブロック ${at}`, ...lines],
  kind,
});

/** One file: the four blocks of its header, and the log blocks after them. */
export const fileFigure: Figure = {
  label: "redo ログファイル 1 本の中",
  boxes: [
    { x: 30, y: 300, width: 620, height: 210, name: "ファイルヘッダー", kind: "area" },
    headerAt(0, ["形式の識別子", "最初の LSN など"]),
    headerAt(1, ["チェックポイント", "の欄"]),
    headerAt(2, ["暗号化の情報", "使わない"], "free"),
    headerAt(3, ["チェックポイント", "の欄"]),
    { x: 670, ...LOG_BLOCK, name: "ログブロック", lines: ["512 バイト"], opens: "block" },
    { x: 800, ...LOG_BLOCK, lines: ["512 バイト"], kind: "full" },
    { x: 930, ...LOG_BLOCK, lines: ["512 バイト"], kind: "full" },
    { x: 220, y: 150, width: 240, height: 56, name: "チェックポイントのスレッド" },
  ],
  lines: [{ path: "M290 206 L265 337" }, { path: "M390 206 L565 337" }],
  texts: [
    { x: 480, y: 250, text: "1 回ごとに、2 つの欄へ交互に書く" },
    { x: 340, y: 494, text: "512 バイト × 4 = 2048 バイト", anchor: "middle" },
    { x: 1070, y: 410, text: "…" },
    {
      x: 40,
      y: 580,
      text: "LSN の、ファイルの中の位置 = 2048 + (LSN − このファイルが受け持つ最初の LSN)",
      isStrong: true,
    },
    { x: 40, y: 608, text: "例: 最初の LSN が 8192 のファイルでは、LSN 8820 の位置は 2048 + 628 = 2676 バイト目" },
  ],
};
