import type { Box, Line } from "./graph";

export type DecisionShape = "hexagon" | "diamond";
export type Size = { width: number; height: number };

// The layout needs the sizes before the boxes are drawn, so boxes.css uses the same numbers
const FONT = 14;
const LINE_HEIGHT = 20;
const BOX_WIDTH = 290;
const TEXT_WIDTH = 244;
const LINE_PADDING = 10;
const CHIP_HEIGHT = 27;
const PHASE_HEIGHT = 24;
const TAG_HEIGHT = 24;
const BORDER = 4;
const HEXAGON_TEXT_WIDTH = 211;
const DIAMOND_TEXT_WIDTH = 190;

/** The number of lines a text takes, counting a half-width character as 0.6 of a full-width one. */
export function lineCount(text: string, width: number): number {
  const units = [...text].reduce((sum, char) => sum + (/[\u0020-\u007e]/.test(char) ? 0.6 : 1), 0);
  if (units * FONT <= width) return 1;
  // A line breaks early when the next character may not start or end a line
  const perLine = Math.floor(width / FONT) - 0.6;
  return Math.ceil(units / perLine);
}

/** Whether the line opens a stretch of steps carried out at a time of their own. */
export function opensPhase(box: Box, index: number): boolean {
  const { phase } = box.lines[index];
  return phase !== undefined && phase !== box.lines[index - 1]?.phase;
}

function lineHeight(line: Line, width: number): number {
  return lineCount(line.text, width) * LINE_HEIGHT + LINE_PADDING + line.moves.length * CHIP_HEIGHT;
}

export function sizeOf(box: Box, shape: DecisionShape): Size {
  if (box.kind === "unstated") return { width: 132, height: 30 };
  const tags = (box.isStart ? TAG_HEIGHT : 0) + (box.isEnd ? TAG_HEIGHT : 0);
  if (box.kind === "actions") {
    const phases = box.lines.filter((_, index) => opensPhase(box, index)).length * PHASE_HEIGHT;
    const lines = box.lines.reduce((sum, line) => sum + lineHeight(line, TEXT_WIDTH), 0);
    return { width: BOX_WIDTH, height: tags + phases + lines + BORDER };
  }
  const [line] = box.lines;
  if (shape === "hexagon") return { width: BOX_WIDTH, height: tags + lineHeight(line, HEXAGON_TEXT_WIDTH) + 12 };
  const text = lineHeight(line, DIAMOND_TEXT_WIDTH) + tags;
  // Text of width w and height t fits in a rhombus of W x H when w / W + t / H <= 1
  const width = 330;
  return { width, height: Math.max(96, Math.ceil(text / (1 - DIAMOND_TEXT_WIDTH / width))) };
}
