import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { OpenedTable, Server, Transaction } from "../server";

/** The parts of the server that ask the storage engine for something. */
export type Asker = "prepare" | "session" | "executor";

/** What crosses the border in a step. */
export type Request = {
  by: Asker;
  /** The operation, as the table of the operations of the model or the flow of the statement names it. */
  name: string;
  /** What this request takes, of what the model says that the operation takes. */
  takes?: string;
  /** What comes back. Undefined where nothing does. */
  gives?: { text: string; isEnd?: boolean };
};

/** The parts of the picture that the step changes or looks at. */
export type Focus =
  | "tableCache"
  | "received"
  | "opened"
  | "format"
  | "cursor"
  | "rowCache"
  | "condition"
  | "rangeEnd"
  | "buffer"
  | "transaction";

/** The comparison of the received row with the end of the range by the server. */
export type Compared = { row: number; isOutside: boolean };

export type Frame = {
  server: Server;
  /** The steps of the flow of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note: string;
  rules: RuleRef[];
  request?: Request;
  /** The records that the step reads of the B+Tree. Undefined where it asks for no row. */
  read?: readonly number[];
  compared?: Compared;
  focus: readonly Focus[];
};

type FrameInput = Omit<Frame, "server" | "focus"> & { focus?: readonly Focus[] };

/** The server that the statement works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;

  constructor(server: Server) {
    this.server = server;
  }

  get opened(): OpenedTable {
    if (this.server.opened === undefined) throw new Error("no table is opened");
    return this.server.opened;
  }

  set(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  setOpened(part: Partial<OpenedTable>): void {
    this.set({ opened: { ...this.opened, ...part } });
  }

  setTransaction(part: Partial<Transaction>): void {
    this.set({ transaction: { ...this.server.transaction, ...part } });
  }

  show({ focus = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, focus, server: this.server });
  }
}
