import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { TransactionId } from "../scale";
import type { Disk, Memory, PageId, Server } from "../server";

/** The parts of the picture other than the pages. "work" is the row with what a startup reads into the memory. */
export type Part = "flush-lsn" | "checkpoint" | "copies" | "redo" | "log" | "work";

/** What the picture points at. The files are the pages of the data files, and the pages those of the buffer pool. */
export type Focus = {
  files?: readonly PageId[];
  pages?: readonly PageId[];
  transactions?: readonly TransactionId[];
  parts?: readonly Part[];
};

export type Frame = {
  server: Server;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  focus?: Focus;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "server" | "path" | "rules" | "result"> & {
  path?: Visit[];
  /** A rule by its name, or with the row of it that the frame takes. */
  rules?: readonly (string | RuleRef)[];
};

/** The row of the limits that hold from the level 1 of the forced recovery on. */
export const LIMITS_FROM_1: RuleRef = { rule: "force-level-limits", part: "rows.1 以上" };

/** The server an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;

  constructor(server: Server) {
    this.server = server;
  }

  get disk(): Disk {
    return this.server.disk;
  }

  get memory(): Memory {
    if (this.server.memory === undefined) throw new Error("the server is stopped");
    return this.server.memory;
  }

  setDisk(part: Partial<Disk>): void {
    this.server = { ...this.server, disk: { ...this.disk, ...part } };
  }

  setMemory(part: Partial<Memory>): void {
    this.server = { ...this.server, memory: { ...this.memory, ...part } };
  }

  show({ path = [], rules = [], ...frame }: FrameInput): void {
    const refs = rules.map((rule) => (typeof rule === "string" ? { rule } : rule));
    this.frames.push({ ...frame, path, rules: refs, server: this.server });
  }
}
