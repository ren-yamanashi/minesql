import { BLOCK, lsnOf } from "../redo-overview/figures/lsn";
import { BYTES, EVENTS, FIRST_DATA, type TransactionId, TRANSACTIONS } from "./scale";

/** `undo` writes the undo log record of a change, before the mini-transaction that changes the data page. */
export type MtrKind = "undo" | "change" | "commit";

/** A mini-transaction that has reserved its range of the log buffer. */
export type Mtr = {
  by: TransactionId;
  kind: MtrKind;
  /** The bytes of data before its first byte and before the byte after its last. */
  data: { from: number; to: number };
  isCopied: boolean;
};

/** `copying` has reserved a range and not copied its records yet. `waiting` sleeps until the LSN of its commit is synchronized. */
export type TransactionState = "idle" | "active" | "copying" | "waiting" | "committed";

export type Transaction = {
  id: TransactionId;
  state: TransactionState;
  /** The page that its mini-transaction holds an X latch on. */
  latched?: string;
  /** The end LSN of its commit, while it waits and after it returned. */
  commitLsn?: number;
};

/** What went down. The buffer of the OS outlives the server but not the OS. */
export type Crash = "server" | "os";

export type Log = {
  transactions: readonly Transaction[];
  /** In the order of their ranges. */
  mtrs: readonly Mtr[];
  /** The dirty pages with the LSN of their first change and of their newest one, the head first. */
  flush: readonly { page: string; lsn: number; newest: number }[];
  /** The LSN up to which the writer wrote to the buffer of the OS. */
  written: number;
  /** The LSN up to which the flusher synchronized to the disk. */
  synced: number;
  crash?: Crash;
};

export const startLog = (): Log => ({
  transactions: TRANSACTIONS.map((id) => ({ id, state: "idle" })),
  mtrs: [],
  flush: [],
  written: lsnOf(FIRST_DATA),
  synced: lsnOf(FIRST_DATA),
});

export const startOf = ({ data }: Mtr): number => lsnOf(data.from);
export const endOf = ({ data }: Mtr): number => lsnOf(data.to);

/** Whether the range of the mini-transaction goes over the end of the data part of a log block. */
export const passesBlock = (mtr: Mtr): boolean => endOf(mtr) - startOf(mtr) > BYTES[mtr.kind];

const reservedData = (log: Log): number => log.mtrs.at(-1)?.data.to ?? FIRST_DATA;

/** The LSN that the next mini-transaction starts at. */
export const currentLsn = (log: Log): number => lsnOf(reservedData(log));

/** The LSN up to which the log buffer has no gap. */
export function copiedLsn(log: Log): number {
  const gap = log.mtrs.find(({ isCopied }) => !isCopied);
  return gap === undefined ? currentLsn(log) : startOf(gap);
}

/** The LSN up to which the redo log is left for the crash recovery. */
export const survivingLsn = (log: Log, crash: Crash): number => (crash === "server" ? log.written : log.synced);

/** The wait event of the threads that wait for the LSN. */
export const eventOf = (lsn: number): number => Math.floor((lsn - 1) / BLOCK) % EVENTS;

export const pageOf = (by: TransactionId, kind: MtrKind): string =>
  kind === "change" ? `ページ ${10 + by}` : `undo ページ ${by}`;

export function transactionOf(log: Log, id: TransactionId): Transaction {
  const found = log.transactions.find((one) => one.id === id);
  if (found === undefined) throw new Error(`no transaction: ${id}`);
  return found;
}

export const setTransaction = (log: Log, id: TransactionId, change: Partial<Transaction>): Log => ({
  ...log,
  transactions: log.transactions.map((one) => (one.id === id ? { ...one, ...change } : one)),
});

export function reserve(log: Log, by: TransactionId, kind: MtrKind): Log {
  const from = reservedData(log);
  return { ...log, mtrs: [...log.mtrs, { by, kind, data: { from, to: from + BYTES[kind] }, isCopied: false }] };
}

export const copy = (log: Log, copied: Mtr): Log => ({
  ...log,
  mtrs: log.mtrs.map((mtr) => (mtr === copied ? { ...mtr, isCopied: true } : mtr)),
});

export const isInFlushList = (log: Log, page: string): boolean => log.flush.some((entry) => entry.page === page);

/** Puts the page that the mini-transaction changed at the head of the flush list, unless the page is dirty already.
 * Either way the end LSN of the mini-transaction becomes the LSN of the newest change of the page. */
export function addToFlushList(log: Log, page: string, mtr: Mtr): Log {
  const newest = endOf(mtr);
  const flush = isInFlushList(log, page)
    ? log.flush.map((entry) => (entry.page === page ? { ...entry, newest } : entry))
    : [{ page, lsn: startOf(mtr), newest }, ...log.flush];
  return { ...log, flush };
}
