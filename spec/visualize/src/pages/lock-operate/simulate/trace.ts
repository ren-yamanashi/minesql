import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import { uniqueRules } from "../lock-table";
import type { Name } from "../scale";
import { closeSpaces, type Server, type Transaction } from "../server";

/** What the picture points at. */
export type Focus = {
  keys?: readonly number[];
  /** The locks by their numbers. */
  locks?: readonly number[];
  names?: readonly Name[];
};

/** The colors that the search for a cycle has given so far, and the cycle that it has found. */
export type Walk = { colors: Partial<Record<Name, number>>; cycle?: readonly Name[] };

export type Frame = {
  server: Server;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  focus?: Focus;
  walk?: Walk;
  /** The record whose wait queue the step is about, or the one of the step before. */
  queue?: number;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "server" | "path" | "result" | "queue"> & { path?: Visit[] };

/** The server that an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;
  private queue?: number;

  constructor(server: Server) {
    this.server = server;
  }

  of(name: Name): Transaction {
    const transaction = this.server.transactions[name];
    if (transaction === undefined) throw new Error(`${name} is not in progress`);
    return transaction;
  }

  set(name: Name, part: Partial<Transaction>): void {
    const transactions = { ...this.server.transactions, [name]: { ...this.of(name), ...part } };
    this.server = { ...this.server, transactions };
  }

  show({ path = [], rules = [], text, note, ...frame }: FrameInput): void {
    this.queue = frame.focus?.keys?.[0] ?? this.queue;
    this.frames.push({
      ...frame,
      path,
      text: text && closeSpaces(text),
      note: note && closeSpaces(note),
      rules: uniqueRules(rules),
      server: this.server,
      queue: this.queue,
    });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): void {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
  }
}
