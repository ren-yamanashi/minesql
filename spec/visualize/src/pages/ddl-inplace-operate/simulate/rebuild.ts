import { type Visit, visits } from "../../operate/simulate/trace";
import {
  byEntry,
  byKey,
  type DdlLogRecord,
  emptyRowLog,
  isOfRebuild,
  type LoggedRow,
  NEW_NAME,
  type NewKey,
  OLD_NAME,
  type RebuildRecord,
  type RowLogRecord,
  type Statement,
  TABLE,
} from "../server";
import { failRebuild } from "./build";
import { endDdl, logDdl, replay, startDdl } from "./ddl-log";
import type { Trace } from "./trace";
import { ROWS } from "./write-rebuild";

/** Prepares a DDL that makes the table anew. */
export function prepareTable(trace: Trace): string {
  startDdl(trace);
  const undone = [{ rule: "prepare-ddl-log" }, { rule: "write-by-operation", part: "rows.2" }];
  logDdl(
    trace,
    { kind: "ファイルの削除", target: `${NEW_NAME}.ibd`, state: "deleted" },
    { kind: "内部形式の破棄", target: NEW_NAME, state: "deleted" },
  );
  trace.set({ newTable: { name: NEW_NAME, rows: [], isDirty: false } });
  trace.show({
    path: visits("inplace", "is-rebuild:yes", "create-new-table"),
    note: "戻すときに要るファイルの削除と内部形式の破棄を、DDL ログに記録し、DDL のトランザクションがその記録を消す",
    rules: undone,
    focus: { parts: ["new table", "ddl log"] },
  });
  logDdl(trace, { kind: "B+Tree の解放", target: `${NEW_NAME} の主キー`, state: "deleted" });
  trace.show({
    path: visits("inplace", "create-btree"),
    note: "新しいテーブルのクラスタ化インデックスの B+Tree を作る。B+Tree の解放も、同じように記録する",
    rules: undone,
    focus: { parts: ["new table", "ddl log"] },
  });
  const isOrderKept = trace.server.statement === "add column";
  trace.set({ rowLog: emptyRowLog(), view: trace.server.rows, next: isOrderKept ? "load" : "scan" });
  trace.show({
    path: visits("inplace", "allocate-row-log"),
    note: "ここから先の DML は、元のテーブルと行ログの両方に書く。走査に使う Read View も、ここで作る",
    rules: [{ rule: "allocate-row-log" }, { rule: "one-row-log" }],
    focus: { parts: ["memory"] },
  });
  return "準備の段が終わった";
}

/** Whether both name one row of the new table, whose primary key is id or (c, id). */
const isSameRow = (statement: Statement, row: LoggedRow, { key, value }: NewKey): boolean =>
  row.key === key && (statement !== "change primary key" || row.value === value);

function applied(statement: Statement, rows: readonly LoggedRow[], record: RebuildRecord): LoggedRow[] {
  const old = "oldKey" in record ? record.oldKey : undefined;
  const replaced = old ?? (record.kind === "削除 (作り直し)" ? undefined : record.row);
  const others = rows.filter((row) => replaced === undefined || !isSameRow(statement, row, replaced));
  if (record.kind === "削除 (作り直し)") return others;
  return [...others, record.row].toSorted(statement === "change primary key" ? byEntry : byKey);
}

function effectOf(record: RebuildRecord): string {
  if (record.kind === "挿入 (作り直し)") return `挿入の記録: id ${record.row.key} の行を、新しいテーブルに入れる`;
  if (record.kind === "削除 (作り直し)")
    return `削除の記録: id ${record.oldKey.key} の行を、削除マークを付けずに新しいテーブルから取り除く`;
  const { row, oldKey } = record;
  return oldKey === undefined
    ? `更新の記録: 主キーが変わらないので、id ${row.key} の行をその場で書き換える`
    : `更新の記録: 主キーが (${oldKey.value}, ${oldKey.key}) から (${row.value}, ${row.key}) に変わるので、行を削除してから挿入する`;
}

const KEEP = { rule: "keep-row-log" };
const APPLY = { rule: "apply-row-log", part: "rows.2" };

function applyAll(trace: Trace, records: readonly RowLogRecord[], from: "file" | "memory", path: Visit[]): void {
  for (const record of records.filter(isOfRebuild)) {
    trace.setNewTable({ rows: applied(trace.server.statement, trace.newTable.rows, record) });
    const entries = record.kind === "削除 (作り直し)" ? [] : [record.row];
    trace.show({
      path,
      note: effectOf(record),
      rules: [APPLY, { rule: "apply-by-record", part: `rows.${ROWS[record.kind]}` }],
      focus: { entries, parts: [from] },
    });
  }
}

/** Applies the block of the file that comes next. */
function applyBlock(trace: Trace, path: Visit[]): void {
  const { rowLog } = trace;
  applyAll(trace, rowLog.blocks[rowLog.applied], "file", path);
  trace.set({ rowLog: { ...rowLog, applied: rowLog.applied + 1 } });
  const last = trace.frames.at(-1);
  if (last !== undefined) last.server = trace.server;
}

/** Applies one block of the row log in the main phase. The row log goes on after the last one. */
export function applyTable(trace: Trace): string {
  const path = visits("inplace", "apply-row-log");
  if (trace.rowLog.hasError) return failRebuild(trace, path, "適用の途中");
  const { blocks, applied: done, memory } = trace.rowLog;
  if (done < blocks.length) {
    applyBlock(trace, path);
    return "一時ファイルのブロックを 1 つ適用した";
  }
  applyAll(trace, memory, "memory", path);
  trace.set({ rowLog: emptyRowLog(), next: "commit" });
  trace.show({
    text: "本体の段の適用を終える",
    note: "行ログは空になるが、解放しない。ここから先の DML も、元のテーブルと行ログの両方に書く",
    rules: [APPLY, KEEP],
    focus: { parts: ["memory", "file"] },
  });
  return "本体の段が終わった。残りの記録は、コミットの段で適用する";
}

const SWAP = { rule: "commit-rebuild" };
const RENAME = [SWAP, { rule: "rename-names" }, { rule: "write-by-operation", part: "rows.2" }];
const KEPT = { rule: "write-by-operation", part: "rows.1" };

function rename(trace: Trace, from: string, to: string): void {
  logDdl(
    trace,
    { kind: "ファイルの名前の変更", target: `${to}.ibd → ${from}.ibd`, state: "deleted" },
    { kind: "内部形式の名前の変更", target: `${to} → ${from}`, state: "deleted" },
  );
}

function swap(trace: Trace): void {
  logDdl(trace, { kind: "動的メタデータの控えの削除", target: "古いテーブル", state: "inserted" });
  trace.set({ rowLog: undefined });
  trace.show({
    path: visits("inplace", "write-ddl-log"),
    note: "古いテーブルの動的メタデータの控えの削除を記録する。適用を終えた行ログは解放する",
    rules: [{ rule: "inplace-ddl-log", part: "rows.2" }, SWAP, KEPT, KEEP],
    focus: { parts: ["ddl log"] },
  });
  rename(trace, TABLE, OLD_NAME);
  trace.set({ tableName: OLD_NAME });
  trace.show({
    path: visits("inplace", "is-rebuilt:yes", "swap-tables"),
    text: `古いテーブルの名前を、${TABLE} から ${OLD_NAME} に変える`,
    note: "戻すときの名前の変更を、ファイルと内部形式のそれぞれについて記録する",
    rules: RENAME,
    focus: { parts: ["table", "ddl log"] },
  });
  rename(trace, NEW_NAME, TABLE);
  trace.setNewTable({ name: TABLE });
  trace.show({
    path: visits("inplace", "swap-tables"),
    text: `新しいテーブルの名前を、${NEW_NAME} から ${TABLE} に変える`,
    note: "名前の変更ごとに記録するので、ここでも 2 件を足す",
    rules: RENAME,
    focus: { parts: ["new table", "ddl log"] },
  });
  logDdl(
    trace,
    { kind: "動的メタデータの控えの削除", target: "古いテーブル", state: "inserted" },
    { kind: "ファイルの削除", target: `${OLD_NAME}.ibd`, state: "inserted" },
  );
  trace.show({
    path: visits("inplace", "drop-old-table"),
    note: "テーブルの削除の流れでも、控えの削除を記録する。ファイルは、コミットの後の再生で消す",
    rules: [SWAP, KEPT],
    focus: { parts: ["ddl log"] },
  });
}

function playCommitted(trace: Trace, { kind, target }: DdlLogRecord): { text: string; note: string } {
  if (kind !== "ファイルの削除")
    return { text: "DDL ログを再生して、控えから古いテーブルの行を消す", note: "行がもう無ければ、何も変わらない" };
  const rows = trace.newTable.rows.map((row) => ({ ...row, isDeleted: false }));
  const { createdBy, ddlId = createdBy } = trace.server;
  trace.set({ tableName: TABLE, rows, createdBy: ddlId, newTable: undefined, next: "committed" });
  return {
    text: "DDL ログを再生して、古いテーブルのファイルを消す",
    note: `${target} が消える。残った新しいテーブルを、ここから先は左の「テーブル ${TABLE}」に描く`,
  };
}

/** Applies the rest of the row log, and puts the new table in the place of the old one. */
export function commitTable(trace: Trace): string {
  trace.show({
    path: visits("inplace", "instruct-commit"),
    note: "ほかのトランザクションが終わるのを待ってから指示する。ここから先は、DML を止めて行う",
    rules: [{ rule: "inplace-phases" }],
  });
  const path = visits("inplace", "apply-rest");
  if (trace.rowLog.hasError) return failRebuild(trace, path, "残りの適用の途中");
  const { blocks, memory } = trace.rowLog;
  if (blocks.length + memory.length === 0) trace.show({ path, note: "残りの記録は無い", rules: [APPLY] });
  for (const _ of blocks) applyBlock(trace, path);
  applyAll(trace, memory, "memory", path);
  swap(trace);
  endDdl(trace, true);
  trace.set({ view: undefined });
  trace.show({
    text: "DDL のトランザクションをコミットする",
    note: "消した記録は消えたまま確定し、挿入した記録が残る",
    rules: [{ rule: "transaction-sync" }, KEPT],
    focus: { parts: ["ddl log"] },
  });
  replay(trace, (record) => playCommitted(trace, record));
  return "テーブルを作り直した";
}

function playRolledBack(trace: Trace, { kind, target }: DdlLogRecord): { text: string } {
  if (kind === "B+Tree の解放") {
    trace.setNewTable({ rows: [], isDirty: false });
    return { text: "DDL ログを再生して、新しいテーブルの B+Tree を解放する" };
  }
  if (kind === "内部形式の破棄") return { text: "DDL ログを再生して、新しいテーブルの内部形式を破棄する" };
  trace.set({ newTable: undefined, next: "rolled back" });
  return { text: `DDL ログを再生して、新しいテーブルのファイル ${target} を消す` };
}

export function rollBackTable(trace: Trace): string {
  endDdl(trace, false);
  trace.set({ rowLog: undefined, view: undefined });
  trace.show({
    text: "DDL のトランザクションをロールバックする",
    note: "準備の段で消した記録が戻って残る。行ログは解放する",
    rules: [{ rule: "write-by-operation", part: "rows.2" }, KEEP],
    focus: { parts: ["ddl log"] },
  });
  replay(trace, (record) => playRolledBack(trace, record));
  return "テーブルは、作り直す前の形のまま残る";
}
