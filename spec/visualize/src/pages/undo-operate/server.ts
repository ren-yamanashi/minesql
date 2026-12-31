import { FIRST_PAGE, PAGE_CELLS, type RowId, ROWS, type SegmentId, type SessionId, SESSIONS, SLOTS } from "./scale";

/** Insertions go to one undo log of a transaction, and updates and delete marks to the other. */
export type LogKind = "insert" | "update";

/** Where an undo log record is. `at` counts the cells of the page from 0. */
export type Pointer = { kind: LogKind; segment: SegmentId; page: number; at: number };

export type Row = {
  value: number;
  isDeleted: boolean;
  /** The ID of the transaction that changed the row last. */
  by: number;
  pointer: Pointer;
};

export type RecordKind = "insert" | "update" | "update-deleted" | "delete";

/** What the row was before a change. The value is there only when the change replaced it. */
export type Old = Omit<Row, "value"> & { value?: number };

export type UndoRecord = { no: number; kind: RecordKind; row: RowId; old?: Old };

/** A cell of an undo page. A header gets the transaction number when its undo log goes in the History List. */
export type Cell = { by: number; number?: number } | UndoRecord;

export type UndoPage = { number: number; cells: readonly Cell[] };

export type LogState = "active" | "kept" | "to-free" | "to-purge";

/** The pages that one undo slot points at. A page of kept updates has the undo logs of several transactions. */
export type UndoLog = { kind: LogKind; state: LogState; pages: readonly UndoPage[] };

/** An undo log in the History List: the page and the cell of its header. */
export type HistoryEntry = { by: number; number: number; page: number; at: number };

export type Segment = {
  slots: readonly (UndoLog | undefined)[];
  /** The newest undo log is the first. */
  history: readonly HistoryEntry[];
  /** The undo logs that left their slots and wait for the purge. */
  waiting: readonly UndoLog[];
  nextPage: number;
};

export type Transaction = {
  id: number;
  segment: SegmentId;
  /** The number that the next undo log record gets. */
  next: number;
  /** That number when the statement in progress began. */
  savepoint: number;
  /** The slots of its undo logs. */
  slots: Partial<Record<LogKind, number>>;
  /** The rows that it changed, which stay locked even when a statement is undone. */
  locked: readonly RowId[];
};

export type Server = {
  rows: Readonly<Partial<Record<RowId, Row>>>;
  segments: Readonly<Record<SegmentId, Segment>>;
  sessions: Readonly<Partial<Record<SessionId, Transaction>>>;
  /** The one counter of the transaction IDs and the transaction numbers. */
  counter: number;
  /** The rollback segment that the next transaction gets. */
  nextSegment: SegmentId;
};

export const isHeader = (cell: Cell): cell is { by: number; number?: number } => "by" in cell;

export const slotOf = ({ segments }: Server, { segment, slots }: Transaction, kind: LogKind): UndoLog | undefined => {
  const slot = slots[kind];
  return slot === undefined ? undefined : segments[segment].slots[slot];
};

/** The cells of the undo log that was written last in the pages, with the place of each. */
export function lastLogOf({ pages }: UndoLog): { page: number; at: number; cell: Cell }[] {
  const cells = pages.flatMap(({ number, cells: list }) => list.map((cell, at) => ({ page: number, at, cell })));
  return cells.slice(cells.findLastIndex(({ cell }) => isHeader(cell)));
}

export type PlacedRecord = { record: UndoRecord; pointer: Pointer };

/** The undo log records of a transaction in progress, from the oldest, as one list of its two undo logs. */
export function recordsOf(server: Server, transaction: Transaction): PlacedRecord[] {
  return (["insert", "update"] as const)
    .flatMap((kind) => {
      const log = slotOf(server, transaction, kind);
      return (log === undefined ? [] : lastLogOf(log)).flatMap(({ page, at, cell }) =>
        isHeader(cell) ? [] : [{ record: cell, pointer: { kind, segment: transaction.segment, page, at } }],
      );
    })
    .sort((one, other) => one.record.no - other.record.no);
}

/** The used cells of the first page, which decide with the number of the pages whether the undo log is kept. */
export const usedCells = ({ pages }: UndoLog): number => pages[0].cells.length;

export const isLastPageFull = ({ pages }: UndoLog): boolean => pages[pages.length - 1].cells.length === PAGE_CELLS;

/** The transaction in progress with the ID. */
export const activeOf = ({ sessions }: Server, id: number): Transaction | undefined =>
  Object.values(sessions).find((transaction) => transaction?.id === id);

/** The session whose transaction keeps the row locked. */
export const lockerOf = ({ sessions }: Server, row: RowId): SessionId | undefined =>
  SESSIONS.find((session) => sessions[session]?.locked.includes(row));

const emptySegment = (nextPage: number): Segment => ({
  slots: Array.from({ length: SLOTS }, () => undefined),
  history: [],
  waiting: [],
  nextPage,
});

/** The transaction that inserted the first rows. Its undo log had the first page of the second tablespace. */
const FIRST_TRANSACTION = 90;
/** The first value that the counter gives out. */
const FIRST_ID = 101;

/** A table with three rows that an earlier transaction inserted, and no undo log. */
export function startServer(): Server {
  const rows = ROWS.slice(0, 3).map((row, at): [RowId, Row] => [
    row,
    {
      value: row * 10,
      isDeleted: false,
      by: FIRST_TRANSACTION,
      pointer: { kind: "insert", segment: 1, page: FIRST_PAGE, at: at + 1 },
    },
  ]);
  return {
    rows: Object.fromEntries(rows),
    segments: { 0: emptySegment(FIRST_PAGE), 1: emptySegment(FIRST_PAGE + 1) },
    sessions: {},
    counter: FIRST_ID,
    nextSegment: 0,
  };
}
