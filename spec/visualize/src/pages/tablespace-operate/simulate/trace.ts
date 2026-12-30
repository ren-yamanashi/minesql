import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { SegmentName, Space } from "../space";

/** What the picture points at. */
export type Focus = {
  pages?: readonly number[];
  extents?: readonly number[];
  segment?: SegmentName;
  /** The line of the free limit, that of the end of the file, or the count of the reserved extents. */
  part?: "limit" | "size" | "reserved";
};

export type Frame = {
  space: Space;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  focus?: Focus;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "space" | "path"> & { path?: Visit[] };

/** The state an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  space: Space;

  constructor(space: Space) {
    this.space = space;
  }

  show({ path = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, space: this.space });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): void {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
  }
}
