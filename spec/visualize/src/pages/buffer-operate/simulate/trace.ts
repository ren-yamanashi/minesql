import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Pool } from "../pool";

export type Part = "table" | "free" | "lru" | "flush" | "redo" | "doublewrite" | "dump";

/** What the picture points at. */
export type Focus = {
  /** The page that the B+Tree asks for. */
  wanted?: number;
  blocks?: readonly number[];
  /** The blocks that a scan from the tail of the LRU list has looked at. */
  scanned?: readonly number[];
  /** Pages of the data file. */
  pages?: readonly number[];
  parts?: readonly Part[];
};

export type Frame = {
  pool: Pool;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  focus?: Focus;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "pool" | "path"> & { path?: Visit[] };

/** The pool an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  pool: Pool;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  show({ path = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, pool: this.pool });
  }
}
