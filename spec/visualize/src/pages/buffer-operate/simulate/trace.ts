import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { CopyFile, Pool } from "../pool";

/** What a note adds when the block read into does not stay the second block of the Old Sublist. */
export const MIDPOINT_MOVED =
  "LRU リストが長くなって境目が末尾側へ 1 つ動いたので、このブロックが Old Sublist の先頭になる。";

export type Part = "table" | "free" | "lru" | "flush" | "redo" | `doublewrite-${CopyFile}` | "dump";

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
  /** Set where another thread acts, and not the one whose operation is shown. */
  isByOther?: boolean;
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
