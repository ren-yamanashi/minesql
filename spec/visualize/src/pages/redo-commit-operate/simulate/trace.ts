import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Log } from "../log";
import type { TransactionId } from "../scale";

export type Part = "flush-list" | "log-buffer" | "os-buffer" | "disk";

/** What the picture points at. */
export type Focus = { transactions?: readonly TransactionId[]; parts?: readonly Part[] };

export type Frame = {
  log: Log;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  focus?: Focus;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "log" | "path"> & { path?: Visit[] };

/** The redo log an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  log: Log;

  constructor(log: Log) {
    this.log = log;
  }

  show({ path = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, log: this.log });
  }
}
