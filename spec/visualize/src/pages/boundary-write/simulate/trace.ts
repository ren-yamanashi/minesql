import type { Request } from "../../boundary-operate/simulate/trace";
import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { OpenedTable, Server, TableRecord, Transaction } from "../server";

/** The parts of the picture that the step changes or looks at. */
export type Focus =
  | "tableCache"
  | "session"
  | "rowBuffer"
  | "reserved"
  | "opened"
  | "format"
  | "cursor"
  | "rangeEnd"
  | "reservedWith"
  | "transaction"
  | "counter";

export type Frame = {
  server: Server;
  /** The steps of the flow of the model that the frame stands for. None for a step that the flow does not have. */
  path: Visit[];
  /** Names the frame. Needed where the frame has no path. */
  text?: string;
  note: string;
  rules: RuleRef[];
  request?: Request;
  /** Set where a step without a request is the work of the storage engine, and not that of the server. */
  isInside?: boolean;
  /** The ids of the records that the step reads of the B+Tree. */
  read?: readonly number[];
  /** The ids of the records that the step writes, or takes back. */
  written?: readonly number[];
  focus: readonly Focus[];
};

type FrameInput = Omit<Frame, "server" | "focus"> & { focus?: readonly Focus[] };

/** The server that the statements work on, and the frames they have shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;
  /** The records as the statement found them, and as the transaction did. */
  private atStatement: readonly TableRecord[];
  private atTransaction: readonly TableRecord[];

  constructor(server: Server) {
    this.server = server;
    this.atStatement = server.records;
    this.atTransaction = server.records;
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

  /** Remembers the records that a rollback of the statement goes back to. */
  startStatement(): void {
    this.atStatement = this.server.records;
  }

  /** Takes back what the statement wrote, or what the whole transaction did. Returns the ids of the records that change. */
  takeBack(scope: "statement" | "transaction"): number[] {
    const before = scope === "statement" ? this.atStatement : this.atTransaction;
    const ids = new Set([...before, ...this.server.records].map(({ id }) => id));
    const isSame = (id: number): boolean =>
      JSON.stringify(before.find((record) => record.id === id)) ===
      JSON.stringify(this.server.records.find((record) => record.id === id));
    const changed = [...ids].filter((id) => !isSame(id));
    this.set({ records: before });
    return changed;
  }

  show({ focus = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, focus, server: this.server });
  }
}
