import { PURGE_THREADS, type RowId, ROWS, type SegmentId, SEGMENTS, type SessionId, SESSIONS } from "./scale";
import { makeView, type ReadView } from "./read-view";

export const LEVELS = ["REPEATABLE READ", "READ COMMITTED"] as const;
export type Level = (typeof LEVELS)[number];

export type LogKind = "insert" | "update";
/** An undo log record, by its transaction and its number. */
export type Pointer = { kind: LogKind; by: number; no: number };

/** A version of a row. The newest one is in the B+Tree. */
export type Version = {
  value: number;
  isDeleted: boolean;
  /** The ID of the transaction that wrote the version. */
  by: number;
  pointer: Pointer;
};

export type RecordKind = "insert" | "update" | "update-deleted" | "delete";
/** What the row was before a change. The value is there only when the change replaced it. */
export type Old = Omit<Version, "value"> & { value?: number };
export type UndoRecord = { no: number; kind: RecordKind; row: RowId; old?: Old };

export type UndoLog = {
  kind: LogKind;
  by: number;
  segment: SegmentId;
  /** The transaction number, which the undo log gets when it goes in the History List. */
  number?: number;
  /** The flag of the header, which an insertion over a row with a delete mark sets too. */
  hasDeleteMark: boolean;
  records: readonly UndoRecord[];
};

export type Transaction = {
  level: Level;
  /** 0 until the first change. */
  id: number;
  segment?: SegmentId;
  /** The number that the next undo log record gets. */
  next: number;
  view?: ReadView;
  /** The rows that it changed, which no other transaction can change before its end. */
  locked: readonly RowId[];
};

export type Server = {
  rows: Readonly<Partial<Record<RowId, Version>>>;
  logs: readonly UndoLog[];
  sessions: Readonly<Partial<Record<SessionId, Transaction>>>;
  /** The sessions with an open Read View, from the one that opened it first. */
  viewOrder: readonly SessionId[];
  /** The one counter of the transaction IDs and the transaction numbers. */
  counter: number;
  /** The rollback segment that the next transaction gets. */
  nextSegment: SegmentId;
  /** The copy that the last round of the purge made. */
  purgeView: ReadView;
  /** The purge has read the undo logs with a transaction number below this. */
  purgeNext: number;
  /** The threads that the last round of the purge used, the coordinator among them: those of the setting before the first one. */
  purgeThreads: number;
  /** The undo logs that the History List had when the last round of the purge started, unset before the first one. */
  purgeHistory?: number;
  /** Whether a transaction has changed a row or ended since the last round of the purge. */
  isActive: boolean;
};

export const recordAt = ({ logs }: Server, { kind, by, no }: Pointer): UndoRecord | undefined =>
  logs.find((log) => log.kind === kind && log.by === by)?.records.find((record) => record.no === no);

/** The version that a record makes of the version after it. */
export const previousOf = (version: Version, old: Old): Version => ({
  ...version,
  ...old,
  value: old.value ?? version.value,
});

/** The versions of the row that can still be made, from the newest, and why there is none before the last. */
export function versionsOf(server: Server, row: RowId): { versions: Version[]; end: "insert" | "purged" } {
  const versions: Version[] = [];
  let version = server.rows[row];
  while (version !== undefined) {
    versions.push(version);
    if (version.pointer.kind === "insert") return { versions, end: "insert" };
    const old = recordAt(server, version.pointer)?.old;
    version = old && previousOf(version, old);
  }
  return { versions, end: "purged" };
}

/** The undo logs in the History List of a rollback segment, or of both, from the oldest. */
export const historyOf = ({ logs }: Server, segment?: SegmentId): (UndoLog & { number: number })[] =>
  logs
    .filter((log): log is UndoLog & { number: number } => log.number !== undefined)
    .filter((log) => segment === undefined || log.segment === segment)
    .toSorted((one, other) => one.number - other.number);

export type Queued = { segment: SegmentId; number: number };

/** The queue of the purge: the rollback segments with an undo log to read, by the number of their oldest one. */
export const purgeQueueOf = (server: Server): Queued[] =>
  SEGMENTS.flatMap((segment) => {
    const next = historyOf(server, segment).find(({ number }) => number >= server.purgeNext);
    return next === undefined ? [] : [{ segment, number: next.number }];
  }).toSorted((one, other) => one.number - other.number);

/** The session whose transaction keeps the row locked. */
export const lockerOf = ({ sessions }: Server, row: RowId): SessionId | undefined =>
  SESSIONS.find((session) => sessions[session]?.locked.includes(row));

/** The IDs of the transactions in progress that have one, from the smallest. */
export const activeIds = ({ sessions }: Pick<Server, "sessions">): number[] =>
  Object.values(sessions)
    .flatMap((transaction) => (transaction === undefined || transaction.id === 0 ? [] : [transaction.id]))
    .sort((one, other) => one - other);

/** The transaction that inserted the first rows. */
const FIRST_TRANSACTION = 90;
/** The first value that the counter gives out. */
const FIRST_ID = 101;

/** A table with three rows that an earlier transaction inserted, and nothing for the purge. */
export function startServer(): Server {
  const rows = ROWS.slice(0, 3).map((row, no): [RowId, Version] => [
    row,
    {
      value: row * 10,
      isDeleted: false,
      by: FIRST_TRANSACTION,
      pointer: { kind: "insert", by: FIRST_TRANSACTION, no },
    },
  ]);
  const counter = FIRST_ID;
  return {
    rows: Object.fromEntries(rows),
    logs: [],
    sessions: {},
    viewOrder: [],
    counter,
    nextSegment: 0,
    purgeView: makeView(0, [], counter),
    purgeNext: 0,
    purgeThreads: PURGE_THREADS,
    isActive: false,
  };
}
