import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Name } from "../scale";
import type { Server, Transaction } from "../server";

export type Part = "counter" | "page" | "ids" | "table" | "numbers";

/** What the picture points at. */
export type Focus = {
  names?: readonly Name[];
  parts?: readonly Part[];
  views?: readonly Name[];
  endings?: readonly Name[];
};

export type Frame = {
  server: Server;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules: RuleRef[];
  focus?: Focus;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "server" | "path" | "rules" | "result"> & { path?: Visit[]; rules?: RuleRef[] };

/** The server that an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;

  constructor(server: Server) {
    this.server = server;
  }

  of(name: Name): Transaction {
    return this.server.transactions[name];
  }

  update(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  set(name: Name, part: Partial<Transaction>): void {
    this.update({ transactions: { ...this.server.transactions, [name]: { ...this.of(name), ...part } } });
  }

  show({ path = [], rules = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, rules, server: this.server });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): void {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
  }
}
