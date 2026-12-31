import type { Box } from "../../map/view";

/** A box of a picture. */
export type FigureBox = Box & {
  /** What the box is, which has a text in `parts.ts`. */
  name?: string;
  /** What the box says besides its name. */
  lines?: readonly string[];
  /**
   * An area holds other boxes, and has its name at the top left.
   * Outside is what the module of the page does not own, full is a part with bytes in it, and free is one without.
   * A label is the name of a line, drawn without a border so that it does not look like a part.
   */
  kind?: "area" | "outside" | "full" | "free" | "label";
  /** The name of the place that the box opens, inside the place of the picture. */
  opens?: string;
  /** What does not take place under the values that the reader chose on the page. */
  isSkipped?: boolean;
};

/** A line of a picture. */
export type FigureLine = {
  path: string;
  /** A line without a head only connects two things. */
  isPlain?: boolean;
  isDashed?: boolean;
  isSkipped?: boolean;
};

export type FigureText = {
  x: number;
  y: number;
  text: string;
  anchor?: "start" | "middle" | "end";
  isStrong?: boolean;
  isSkipped?: boolean;
};

/** A picture as data, so that one component draws every level and one test checks them all. */
export type Figure = {
  label: string;
  boxes: readonly FigureBox[];
  lines: readonly FigureLine[];
  texts: readonly FigureText[];
};
