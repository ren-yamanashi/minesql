import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Entry, Index, NewTable, RowLog, Server } from "../server";

/** What the picture points at. */
export type Focus = {
  keys?: readonly number[];
  /** Entries of the index, or rows of the new table. */
  entries?: readonly Entry[];
  parts?: readonly ("build file" | "memory" | "file" | "ddl log" | "table" | "new table" | "index" | "reader")[];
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

export type FrameInput = Omit<Frame, "server" | "path" | "result"> & { path?: Visit[] };

/** The server that an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;

  constructor(server: Server) {
    this.server = server;
  }

  get index(): Index {
    if (this.server.index === undefined) throw new Error("no index is there");
    return this.server.index;
  }

  get newTable(): NewTable {
    if (this.server.newTable === undefined) throw new Error("no new table is there");
    return this.server.newTable;
  }

  get rowLog(): RowLog {
    if (this.server.rowLog === undefined) throw new Error("no row log is allocated");
    return this.server.rowLog;
  }

  set(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  setIndex(part: Partial<Index>): void {
    this.set({ index: { ...this.index, ...part } });
  }

  setNewTable(part: Partial<NewTable>): void {
    this.set({ newTable: { ...this.newTable, ...part } });
  }

  show({ path = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, server: this.server });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): Frame[] {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
    return this.frames;
  }
}
