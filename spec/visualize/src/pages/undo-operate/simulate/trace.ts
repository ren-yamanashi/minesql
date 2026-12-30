import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { RowId, SegmentId, SessionId } from "../scale";
import type { LogKind, Pointer, Segment, Server, Transaction, UndoLog } from "../server";

/** What the picture points at. */
export type Focus = {
  rows?: readonly RowId[];
  records?: readonly Pointer[];
  sessions?: readonly SessionId[];
  slots?: readonly { segment: SegmentId; slot: number }[];
  /** The rollback segments whose History List the step changes. */
  histories?: readonly SegmentId[];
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

/** The server that an operation of one session works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  readonly session: SessionId;
  server: Server;

  constructor(server: Server, session: SessionId) {
    this.server = server;
    this.session = session;
  }

  get transaction(): Transaction {
    const transaction = this.server.sessions[this.session];
    if (transaction === undefined) throw new Error("the session has no transaction");
    return transaction;
  }

  get segment(): Segment {
    return this.server.segments[this.transaction.segment];
  }

  setTransaction(part: Partial<Transaction>): void {
    const sessions = { ...this.server.sessions, [this.session]: { ...this.transaction, ...part } };
    this.server = { ...this.server, sessions };
  }

  setSegment(part: Partial<Segment>): void {
    const segments = { ...this.server.segments, [this.transaction.segment]: { ...this.segment, ...part } };
    this.server = { ...this.server, segments };
  }

  /** Puts the undo log in the slot, or empties the slot. */
  setSlot(slot: number, log: UndoLog | undefined): void {
    this.setSegment({ slots: this.segment.slots.map((one, at) => (at === slot ? log : one)) });
  }

  /** The place of the undo log of the transaction, for the picture. */
  slotFocus(kind: LogKind): NonNullable<Focus["slots"]> {
    const { segment, slots } = this.transaction;
    const slot = slots[kind];
    return slot === undefined ? [] : [{ segment, slot }];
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
