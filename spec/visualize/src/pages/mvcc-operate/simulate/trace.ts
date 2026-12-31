import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { RowId, SessionId } from "../scale";
import type { Server, Transaction, UndoLog } from "../server";

/** What the picture points at. */
export type Focus = {
  /** Versions of a row, counted from the newest. */
  versions?: readonly { row: RowId; at: number }[];
  sessions?: readonly SessionId[];
  views?: readonly (SessionId | "purge")[];
  /** The transactions whose undo logs of updates the step reads or changes. */
  logs?: readonly number[];
  /** Whether the step looks at the first rollback segment of the queue of the purge. */
  isQueueHead?: boolean;
  /** Whether the step decides the threads of the purge. */
  isThreads?: boolean;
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

  transactionOf(by: SessionId): Transaction {
    const transaction = this.server.sessions[by];
    if (transaction === undefined) throw new Error("the session has no transaction");
    return transaction;
  }

  set(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  setTransaction(by: SessionId, part: Partial<Transaction>): void {
    this.set({ sessions: { ...this.server.sessions, [by]: { ...this.transactionOf(by), ...part } } });
  }

  setLog(kind: UndoLog["kind"], by: number, part: Partial<UndoLog>): void {
    this.set({ logs: this.server.logs.map((log) => (log.kind === kind && log.by === by ? { ...log, ...part } : log)) });
  }

  /** Closes the Read View of the session, if it has one. */
  closeView(by: SessionId): void {
    this.setTransaction(by, { view: undefined });
    this.set({ viewOrder: this.server.viewOrder.filter((one) => one !== by) });
  }

  show({ path = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, server: this.server });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): void {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
  }
}
