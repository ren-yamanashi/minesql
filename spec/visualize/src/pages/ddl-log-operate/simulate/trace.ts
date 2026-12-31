import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Ddl, NewRecord, Server } from "../server";

/** What the picture points at, by the IDs. */
export type Focus = {
  records?: readonly number[];
  files?: readonly number[];
  formats?: readonly number[];
  definitions?: readonly number[];
  metadata?: readonly number[];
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

  get ddl(): Ddl {
    if (this.server.ddl === undefined) throw new Error("no DDL is in progress");
    return this.server.ddl;
  }

  set(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  /** Changes the server that the last step shows, too. */
  setLast(part: Partial<Server>): void {
    this.set(part);
    const last = this.frames.at(-1);
    if (last !== undefined) last.server = this.server;
  }

  /** Adds a record of the thread with the next ID, and returns the ID. */
  insert(record: NewRecord, pending?: "inserted"): number {
    const { nextRecord: id, thread, log } = this.server;
    this.set({ log: [...log, { ...record, id, thread, pending }], nextRecord: id + 1 });
    return id;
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
