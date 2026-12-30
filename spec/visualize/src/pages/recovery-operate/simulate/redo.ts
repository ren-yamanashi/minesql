import { RECORD, type TransactionId } from "../scale";
import {
  applyChange,
  type Change,
  currentLsn,
  endOf,
  inState,
  type LogRecord,
  type PageId,
  seenPage,
  type Transaction,
} from "../server";
import type { Trace } from "./trace";

export function setTransaction(trace: Trace, next: Transaction): void {
  trace.setMemory({ transactions: trace.memory.transactions.map((one) => (one.id === next.id ? next : one)) });
}

type PageChange = { page: PageId; change: Change };

/** Commits a mini-transaction: its records go to the log buffer, and its pages become dirty. Returns its end LSN. */
export function commitMtr(trace: Trace, by: TransactionId, changes: readonly PageChange[]): number {
  const from = currentLsn(trace.disk, trace.memory);
  const isAlone = changes.length === 1;
  const mark = { start: from + changes.length * RECORD, by, isAlone: false };
  const records: LogRecord[] = changes.map((one, at) => ({ ...one, start: from + at * RECORD, by, isAlone }));
  const written = isAlone ? records : [...records, mark];
  const end = from + written.length * RECORD;
  const pages = { ...trace.memory.pages };
  for (const { page, change } of changes) {
    const { body, firstLsn = from } = pages[page] ?? seenPage(trace.server, page);
    pages[page] = { lsn: end, body: applyChange(body, change), firstLsn };
  }
  trace.setMemory({ log: [...trace.memory.log, ...written], pages });
  return end;
}

/** Synchronizes the redo log up to the LSN. Returns the transactions whose commits return by it. */
export function sync(trace: Trace, upTo: number): TransactionId[] {
  const { disk, memory } = trace;
  const isCome = (record: LogRecord) => endOf(record) <= upTo;
  trace.setDisk({ redo: [...disk.redo, ...memory.log.filter(isCome)] });
  trace.setMemory({ log: memory.log.filter((record) => !isCome(record)) });
  const returned = inState(memory, "waiting").filter((id) =>
    memory.transactions.some((one) => one.id === id && (one.commitLsn ?? Infinity) <= upTo),
  );
  for (const id of returned) setTransaction(trace, { id, state: "committed" });
  return returned;
}

export const namesOf = (ids: readonly TransactionId[]): string => ids.map((id) => `トランザクション ${id}`).join("、");
