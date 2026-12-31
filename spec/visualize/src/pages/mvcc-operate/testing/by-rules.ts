import type { RowId, SegmentId, SessionId } from "../scale";
import type { Operation } from "../simulate/run";

// What the rules expect of each operation, written out without a version, an undo log record or a comparison of IDs: a
// view is a copy of the committed rows, and nothing here is taken from the simulation.

type Row = { value: number; isDeleted: boolean; by: number };
type Rows = ReadonlyMap<RowId, Row>;

/** What was committed when a Read View was made. */
export type Snapshot = { rows: Rows; ended: ReadonlySet<number>; counter: number };

type Session = {
  isRepeatable: boolean;
  id: number;
  segment?: SegmentId;
  snapshot?: Snapshot;
  /** The rows as the transaction found them before it changed each. */
  found: Rows;
  hasUpdate: boolean;
  /** By `delete-mark-flag-clear`: a delete mark, or an insertion over a row with one. */
  hasDelete: boolean;
};

type Ended = { number: number; by: number; segment: SegmentId; hasDelete: boolean };

export type Expected = {
  /** The newest version of each row, delete-marked ones included. */
  rows: Rows;
  sessions: ReadonlyMap<SessionId, Session>;
  ended: ReadonlySet<number>;
  /** The undo logs of updates that the purge has not read, from the oldest. */
  history: readonly Ended[];
  counter: number;
  begun: number;
  /** What the last round of the purge took for the oldest view. */
  purged: Snapshot;
  /** The sessions with a snapshot, from the oldest one. */
  open: readonly SessionId[];
  /** The threads that the last round of the purge used. */
  threads: number;
  /** The length of `history` when the last round of the purge started. */
  measured: number;
  /** Whether a transaction changed a row or ended after the last round of the purge. */
  hasWork: boolean;
};

const FIRST = 90;
const FIRST_ID = 101;
/** By `purge-threads-default`, for more than 16 CPUs. */
const SET_THREADS = 4;

export function startExpected(): Expected {
  const rows = new Map([10, 20, 30].map((id) => [id as RowId, { value: id * 10, isDeleted: false, by: FIRST }]));
  const ended = new Set([FIRST]);
  return {
    rows,
    sessions: new Map(),
    ended,
    history: [],
    counter: FIRST_ID,
    begun: 0,
    purged: { rows, ended, counter: FIRST_ID },
    open: [],
    threads: SET_THREADS,
    measured: 0,
    hasWork: false,
  };
}

/** The rows without the changes of the transactions in progress. */
function committedRows({ rows, sessions }: Expected): Rows {
  const committed = new Map(rows);
  for (const { found } of sessions.values()) {
    for (const [id, row] of found) {
      if (row.by === 0) committed.delete(id);
      else committed.set(id, row);
    }
  }
  return committed;
}

const snapshotOf = (state: Expected): Snapshot => ({
  rows: committedRows(state),
  ended: state.ended,
  counter: state.counter,
});

/** The value that a read gives by `view-creation` and `visibility`: the snapshot, under the own changes. */
export function expectedRead(state: Expected, by: SessionId, row: RowId): number | undefined {
  const session = state.sessions.get(by);
  const isOwn = session?.found.has(row) ?? false;
  const { rows } = session?.snapshot ?? snapshotOf(state);
  const seen = isOwn ? state.rows.get(row) : rows.get(row);
  return seen === undefined || seen.isDeleted ? undefined : seen.value;
}

const without = <K, V>(map: ReadonlyMap<K, V>, key: K): Map<K, V> => new Map([...map].filter(([one]) => one !== key));

function change(state: Expected, by: SessionId, row: RowId, value: number | undefined): Expected {
  const session = state.sessions.get(by)!;
  const isFirst = session.id === 0;
  const id = isFirst ? state.counter : session.id;
  const now = state.rows.get(row);
  // The ID 0 stands for a row that was not there
  const found = session.found.has(row)
    ? session.found
    : new Map([...session.found, [row, now ?? { value: 0, isDeleted: false, by: 0 }] as const]);
  return {
    ...state,
    hasWork: true,
    counter: state.counter + (isFirst ? 1 : 0),
    begun: state.begun + (isFirst ? 1 : 0),
    rows: new Map([...state.rows, [row, { value: value ?? now!.value, isDeleted: value === undefined, by: id }]]),
    sessions: new Map([
      ...state.sessions,
      [
        by,
        {
          ...session,
          id,
          segment: isFirst ? ((state.begun % 2) as SegmentId) : session.segment,
          found,
          hasUpdate: session.hasUpdate || now !== undefined,
          hasDelete: session.hasDelete || value === undefined || (now?.isDeleted ?? false),
        },
      ],
    ]),
  };
}

function end(state: Expected, by: SessionId): Expected {
  const { id, segment, hasUpdate, hasDelete } = state.sessions.get(by)!;
  return {
    ...state,
    hasWork: true,
    sessions: without(state.sessions, by),
    open: state.open.filter((one) => one !== by),
    ended: id === 0 ? state.ended : new Set([...state.ended, id]),
    counter: state.counter + (hasUpdate ? 1 : 0),
    history: hasUpdate
      ? [...state.history, { number: state.counter, by: id, segment: segment!, hasDelete }]
      : state.history,
  };
}

function rollBack(state: Expected, by: SessionId): Expected {
  const rows = new Map(state.rows);
  for (const [id, row] of state.sessions.get(by)!.found) {
    // By `remove-restored-delete-marked`, over the transactions that had ended for the purge
    if (row.by === 0 || (row.isDeleted && state.purged.ended.has(row.by))) rows.delete(id);
    else rows.set(id, row);
  }
  return end({ ...state, rows }, by);
}

/** By `adjust-threads`: one more for a longer History List, up to the setting, or else one less after work, down to 1. */
function threadsOf({ threads, measured, hasWork, history }: Expected): number {
  if (history.length > measured) return threads < SET_THREADS ? threads + 1 : threads;
  return hasWork && threads > 1 ? threads - 1 : threads;
}

/** By `purge-view`, `purge-view-without-open-view`, `purge-limit` and `clustered-removable`. */
function purge(state: Expected): Expected {
  const [oldest] = state.open;
  const purged = (oldest === undefined ? undefined : state.sessions.get(oldest)?.snapshot) ?? snapshotOf(state);
  const read = state.history.filter(({ number }) => number < purged.counter).map(({ by }) => by);
  return {
    ...state,
    purged,
    threads: threadsOf(state),
    measured: state.history.length,
    hasWork: false,
    history: state.history.filter(({ by }) => !read.includes(by)),
    rows: new Map([...state.rows].filter(([, { isDeleted, by }]) => !isDeleted || !read.includes(by))),
  };
}

export function expectedAfter(state: Expected, operation: Operation): Expected {
  if (operation.kind === "purge") return purge(state);
  const { by } = operation;
  switch (operation.kind) {
    case "begin": {
      const isRepeatable = operation.level === "REPEATABLE READ";
      const session = { isRepeatable, id: 0, found: new Map(), hasUpdate: false, hasDelete: false };
      return { ...state, sessions: new Map([...state.sessions, [by, session]]) };
    }
    case "read": {
      const session = state.sessions.get(by)!;
      if (!session.isRepeatable || session.snapshot !== undefined) return state;
      const sessions = new Map([...state.sessions, [by, { ...session, snapshot: snapshotOf(state) }]]);
      return { ...state, sessions, open: [...state.open, by] };
    }
    case "commit":
      return end(state, by);
    case "rollback":
      return rollBack(state, by);
    case "delete":
      return change(state, by, operation.row, undefined);
    default:
      return change(state, by, operation.row, operation.value);
  }
}
