import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Server, Table } from "../server";
import type { Statement } from "../statement";

export type Place = "table" | "other" | "old";

/** What the picture points at. */
export type Focus = {
  /** A change of the statement, by its place. */
  change?: number;
  /** The columns, or the rows by their `id`, of one of the tables. */
  at?: Place;
  columns?: readonly string[];
  rows?: readonly number[];
  parts?: readonly ("method" | "row version" | "name" | "mark" | "keys" | "log" | "collected")[];
  /** A row of the result of a read, by its place. */
  read?: number;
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

  get statement(): Statement {
    if (this.server.statement === undefined) throw new Error("no statement is there");
    return this.server.statement;
  }

  get other(): Table {
    if (this.server.other === undefined) throw new Error("no other table is there");
    return this.server.other;
  }

  set(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  setStatement(part: Partial<Statement>): void {
    this.set({ statement: { ...this.statement, ...part } });
  }

  setTable(part: Partial<Table>): void {
    this.set({ table: { ...this.server.table, ...part } });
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

export const ruleRef = (rule: string, part?: string): RuleRef => (part === undefined ? { rule } : { rule, part });
