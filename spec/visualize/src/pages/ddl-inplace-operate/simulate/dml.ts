import type { Name } from "../scale";
import {
  byKey,
  type Change,
  holderOf,
  isRebuild,
  isRebuilt,
  isUnique,
  type Row,
  rowOf,
  type Server,
  type Transaction,
} from "../server";
import type { FrameInput, Trace } from "./trace";
import { type EntryChange, writeEntry } from "./write";
import { isRebuilding, writeRebuild } from "./write-rebuild";

export type Dml =
  | { by: Name; kind: "insert" | "update"; key: number; value: number }
  | { by: Name; kind: "delete"; key: number };

export const dmlText = (dml: Dml): string => {
  const { by, kind, key } = dml;
  if (kind === "insert") return `${by} が id ${key}、c ${dml.value} の行を挿入する`;
  return kind === "update" ? `${by} が id ${key} の c を ${dml.value} に更新する` : `${by} が id ${key} の行を削除する`;
};

/**
 * Whether the finished unique index has the value where the change could not go on: in an entry of a row that another
 * open transaction changed, whose lock the change would wait for, or once the DDL has ended, when it is an error.
 */
function isTaken(server: Server, { by, value }: Extract<Dml, { value: number }>): boolean {
  const { next, statement, index } = server;
  if (!isUnique(statement) || index?.state !== "完了" || index.isCorrupted) return false;
  return index.entries.some((entry) => {
    if (entry.value !== value) return false;
    const row = rowOf(server, entry.key);
    const holder = row && holderOf(server, row);
    return (next === "committed" && !entry.isDeleted) || (holder !== undefined && holder !== by);
  });
}

export function canChange(server: Server, dml: Dml): boolean {
  // An update of c would change the primary key (c, id), and two rows could have the same id
  if (isRebuilt(server) && server.statement === "change primary key") return false;
  // The commit phase takes the exclusive metadata lock, which the DDL has until it is rolled back
  if (server.next === "roll back" && server.failedAt === "commit") return false;
  const row = rowOf(server, dml.key);
  const holder = row && holderOf(server, row);
  if (holder !== undefined && holder !== dml.by) return false;
  const isThere = row !== undefined && !row.isDeleted;
  if (dml.kind === "insert") return !isThere && !isTaken(server, dml);
  return isThere && (dml.kind === "delete" || (dml.value !== row.value && !isTaken(server, dml)));
}

/** The transaction of the reader, which its first change starts. */
function transactionOf(trace: Trace, by: Name): Transaction {
  const { transactions, nextId } = trace.server;
  const known = transactions[by];
  if (known !== undefined) return known;
  trace.set({ nextId: nextId + 1 });
  return { id: nextId, changes: [] };
}

function putRow(trace: Trace, key: number, row: Row | undefined): void {
  const others = trace.server.rows.filter((one) => one.key !== key);
  trace.set({ rows: row === undefined ? others : [...others, row].toSorted(byKey) });
}

/** Takes the entry of the row out of the index and puts that of the new one in, as far as there are any. */
function writeEntries(trace: Trace, old: Row | undefined, now: Row | undefined, by: number, isRollback = false): void {
  const changes: EntryChange[] = [];
  if (old !== undefined && !old.isDeleted) changes.push({ kind: "削除", entry: old, by, isRollback });
  if (now !== undefined && !now.isDeleted) changes.push({ kind: "挿入", entry: now, by, isRollback });
  for (const { entry, ...change } of changes)
    writeEntry(trace, { ...change, entry: { value: entry.value, key: entry.key } });
}

const CHANGES = {
  insert: "クラスタ化インデックスに、行を挿入する",
  update: "クラスタ化インデックスの行を更新する",
  delete: "クラスタ化インデックスの行に、削除マークを付ける",
} as const;

/** What the step of the clustered index says of the place of the change. */
function placeOf(server: Server): Pick<FrameInput, "note" | "rules"> {
  if (isRebuilding(server))
    return {
      note: "元のテーブルの B+Tree に書く。新しいテーブルには書かない",
      rules: [{ rule: "row-log-of-rebuild" }],
    };
  if (isRebuilt(server)) return { note: "作り直したテーブルにだけ書く。行ログは、もう無い" };
  return { note: !isRebuild(server.statement) && !server.index ? "c のインデックスは、まだ無い" : undefined };
}

export function changeRow(trace: Trace, dml: Dml): string {
  const { by, kind, key } = dml;
  const { id, changes } = transactionOf(trace, by);
  const before = rowOf(trace.server, key);
  const value = kind === "delete" ? (before?.value ?? 0) : dml.value;
  const now: Row = { key, value, by: id, isDeleted: kind === "delete" };
  putRow(trace, key, now);
  trace.set({ transactions: { ...trace.server.transactions, [by]: { id, changes: [...changes, { key, before }] } } });
  trace.show({
    text: CHANGES[kind],
    ...placeOf(trace.server),
    focus: { keys: [key] },
  });
  if (isRebuilding(trace.server)) writeRebuild(trace, before, now);
  writeEntries(trace, before, now, id);
  return `${by} のトランザクションが進行中`;
}

function undo(trace: Trace, { key, before }: Change, by: number): void {
  const now = rowOf(trace.server, key);
  const isLogged = isRebuilding(trace.server);
  // The undo of an insert is the only one that writes the row log of a rebuild before the B+Tree
  if (isLogged && before === undefined) writeRebuild(trace, now, before);
  writeEntries(trace, now, before, by, true);
  putRow(trace, key, before);
  trace.show({
    text: "クラスタ化インデックスの行を、変更の前に戻す",
    note: before === undefined ? `id ${key} の行を消す` : `id ${key} の行を、c ${before.value} のバージョンに戻す`,
    rules: isLogged ? [{ rule: "row-log-of-rebuild" }] : undefined,
    focus: { keys: [key] },
  });
  if (isLogged && before !== undefined) writeRebuild(trace, now, before);
}

const COMMIT_NOTES = {
  index: "コミットでは、行ログにも、作るインデックスにも書かない",
  rebuild: "コミットでは、行ログにも、新しいテーブルにも書かない",
} as const;

/** Ends the transaction, which undoes its changes from the newest when it rolls back. */
export function endTransaction(trace: Trace, by: Name, isCommitted: boolean): string {
  const { id, changes } = transactionOf(trace, by);
  if (!isCommitted) for (const change of changes.toReversed()) undo(trace, change, id);
  trace.set({ transactions: { ...trace.server.transactions, [by]: undefined } });
  trace.show({
    text: `${by} のトランザクションが終わる`,
    note: isCommitted
      ? COMMIT_NOTES[isRebuild(trace.server.statement) ? "rebuild" : "index"]
      : "すべての変更を戻し終えた",
  });
  return `${by} のトランザクションは、${isCommitted ? "コミットした" : "ロールバックした"}`;
}
