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
  | { by: Name; kind: "update id"; key: number; newKey: number }
  | { by: Name; kind: "delete"; key: number };

export const dmlText = (dml: Dml): string => {
  const { by, kind, key } = dml;
  if (kind === "insert") return `${by} が id ${key}、c ${dml.value} の行を挿入する`;
  if (kind === "update id") return `${by} が id ${key} の行の id を ${dml.newKey} に更新する`;
  return kind === "update" ? `${by} が id ${key} の c を ${dml.value} に更新する` : `${by} が id ${key} の行を削除する`;
};

/**
 * Whether the finished unique index has the value where the change could not go on: in an entry of a row that another
 * open transaction changed, whose lock the change would wait for, or once the DDL has ended, when it is an error.
 * The entry of a row that moves to another key does not count, since the change marks it as deleted first.
 */
function isTaken(server: Server, by: Name, value: number, movedKey?: number): boolean {
  const { next, statement, index } = server;
  if (!isUnique(statement) || index?.state !== "完了" || index.isCorrupted) return false;
  return index.entries.some((entry) => {
    if (entry.value !== value || entry.key === movedKey) return false;
    const row = rowOf(server, entry.key);
    const holder = row && holderOf(server, row);
    return (next === "committed" && !entry.isDeleted) || (holder !== undefined && holder !== by);
  });
}

/** Whether another open transaction changed the row, so that a change would wait for its lock. */
function isLocked(server: Server, by: Name, row: Row | undefined): boolean {
  const holder = row && holderOf(server, row);
  return holder !== undefined && holder !== by;
}

const isLive = (row: Row | undefined): row is Row => row !== undefined && !row.isDeleted;

export function canChange(server: Server, dml: Dml): boolean {
  // An update of c would change the primary key (c, id), and two rows could have the same id
  if (isRebuilt(server) && server.statement === "change primary key") return false;
  // The commit phase takes the exclusive metadata lock, which the DDL has until it is rolled back
  if (server.next === "roll back" && server.failedAt === "commit") return false;
  const row = rowOf(server, dml.key);
  if (isLocked(server, dml.by, row)) return false;
  if (dml.kind === "insert") return !isLive(row) && !isTaken(server, dml.by, dml.value);
  if (!isLive(row)) return false;
  if (dml.kind === "update id") {
    const target = rowOf(server, dml.newKey);
    return !isLive(target) && !isLocked(server, dml.by, target) && !isTaken(server, dml.by, row.value, dml.key);
  }
  return dml.kind === "delete" || (dml.value !== row.value && !isTaken(server, dml.by, dml.value));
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

/** Writes a version of a row to the clustered index, and to the row log of a rebuild. */
function writeRow(
  trace: Trace,
  by: Name,
  version: Omit<Row, "by">,
  frame: Pick<FrameInput, "text" | "note" | "rules">,
): { before?: Row; now: Row } {
  const { key } = version;
  const { id, changes } = transactionOf(trace, by);
  const before = rowOf(trace.server, key);
  const now: Row = { ...version, by: id };
  putRow(trace, key, now);
  trace.set({ transactions: { ...trace.server.transactions, [by]: { id, changes: [...changes, { key, before }] } } });
  trace.show({ ...frame, focus: { keys: [key] } });
  if (isRebuilding(trace.server)) writeRebuild(trace, before, now);
  return { before, now };
}

/** Changes the primary key of a row: the clustered index gets a delete mark and a new row before the index on c. */
function moveRow(trace: Trace, { by, key, newKey }: Extract<Dml, { newKey: number }>): void {
  const value = rowOf(trace.server, key)?.value ?? 0;
  const { note, rules } = placeOf(trace.server);
  const isLogged = isRebuilding(trace.server) && !trace.rowLog.hasError;
  const { before } = writeRow(
    trace,
    by,
    { key, value, isDeleted: true },
    {
      text: CHANGES.delete,
      note: `主キーの値を変える更新は、行をその場で書き換えない。id ${key} の行に削除マークを付けてから、id ${newKey} の行を挿入する${isLogged ? "。行ログでも、削除と挿入の 2 つの記録に分ける" : ""}`,
      rules,
    },
  );
  const moved = `id ${newKey} の行に、id ${key} の行の c の値 ${value} を入れる`;
  const { now } = writeRow(
    trace,
    by,
    { key: newKey, value, isDeleted: false },
    { text: CHANGES.insert, note: note === undefined ? moved : `${moved}。${note}`, rules },
  );
  writeEntries(trace, before, now, now.by);
}

export function changeRow(trace: Trace, dml: Dml): string {
  const { by, kind, key } = dml;
  if (kind === "update id") moveRow(trace, dml);
  else {
    const value = kind === "delete" ? (rowOf(trace.server, key)?.value ?? 0) : dml.value;
    const frame = { text: CHANGES[kind], ...placeOf(trace.server) };
    const { before, now } = writeRow(trace, by, { key, value, isDeleted: kind === "delete" }, frame);
    writeEntries(trace, before, now, now.by);
  }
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

/** The note of a commit while the DDL keeps a row log. */
const commitNote = ({ rowLog, statement }: Server): string | undefined =>
  rowLog === undefined ? undefined : COMMIT_NOTES[isRebuild(statement) ? "rebuild" : "index"];

/** Ends the transaction, which undoes its changes from the newest when it rolls back. */
export function endTransaction(trace: Trace, by: Name, isCommitted: boolean): string {
  const { id, changes } = transactionOf(trace, by);
  if (!isCommitted) for (const change of changes.toReversed()) undo(trace, change, id);
  trace.set({ transactions: { ...trace.server.transactions, [by]: undefined } });
  trace.show({
    text: `${by} のトランザクションが終わる`,
    note: isCommitted ? commitNote(trace.server) : "すべての変更を戻し終えた",
  });
  return `${by} のトランザクションは、${isCommitted ? "コミットした" : "ロールバックした"}`;
}
