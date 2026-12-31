import { visits } from "../../operate/simulate/trace";
import { ROW_LIMIT } from "../scale";
import { byPrimaryKey, idOf, maxRecord, NEW_NAME, type Row, type Table } from "../server";
import { convert, newTable } from "./definition";
import { commit, dropOld, swap } from "./finish";
import { ruleRef, type Trace } from "./trace";

/** Says that the record of the new table can be too long, which fails the statement. */
export function failBySize(trace: Trace, table: Table, path: ReturnType<typeof visits>): string {
  trace.setStatement({ error: "行が大きすぎる" });
  trace.show({
    path,
    note: `新しい定義の行の最大は ${maxRecord(table)} バイトで、上限の ${ROW_LIMIT} バイトを超える。そのため、テーブルを作れない`,
    focus: { parts: ["method"] },
  });
  return "エラー: 行が大きすぎる。テーブルは変わらない";
}

function prepare(trace: Trace, to: Table): void {
  trace.set({ other: to });
  trace.show({
    path: visits("inplace", "instruct-prepare", "is-rebuild:yes", "create-new-table"),
    note: `${NEW_NAME} は、変更した後の定義を持つ。行はまだ無い`,
    rules: [ruleRef("inplace-phases"), ruleRef("prepare-ddl-log"), ruleRef("rebuilt-row-version")],
    focus: { at: "other", parts: ["row version", "name"] },
  });
  trace.show({
    path: visits("inplace", "create-btree", "allocate-row-log"),
    note: "他のトランザクションが変えた行を受け取るために割り当てる。このシミュレーションでは、空のままになる",
    rules: [ruleRef("allocate-row-log")],
  });
}

function build(trace: Trace, from: Table): void {
  const converted = from.rows.map((row) => convert(row, from, trace.other, trace.statement.changes));
  const rows = converted.map(({ row }) => row);
  const isDefaultRead = converted.some(({ defaults }) => defaults.length > 0);
  const reading = isDefaultRead ? [ruleRef("read-old-record")] : [];
  const readNote = isDefaultRead ? "値の無いカラムには、控えた既定値を使う" : "";
  const start = visits("inplace", "instruct-main", "build");
  const ids = from.rows.map((row) => idOf(from, row));
  const isOrderKept = !trace.statement.changes.some(({ kind }) => kind === "add primary key");
  if (isOrderKept) {
    load(trace, rows, {
      path: [...start, ...visits("build-index", "is-order-kept:yes", "load-in-scan-order")],
      note: [`主キーが変わらないので、並べ替えない`, readNote].filter(Boolean).join("。"),
      rules: [ruleRef("keep-scan-order"), ruleRef("bulk-load-no-redo"), ...reading],
    });
    return;
  }
  trace.set({ collected: rows });
  trace.show({
    path: [...start, ...visits("build-index", "is-order-kept:no", "scan")],
    note: ["主キーが変わるので、読んだ順には入れられない", readNote].filter(Boolean).join("。"),
    rules: reading,
    focus: { at: "table", rows: ids, parts: ["collected"] },
  });
  const sorted = rows.toSorted(byPrimaryKey(trace.other));
  trace.set({ collected: sorted });
  trace.show({
    path: visits("build-index", "sort"),
    note: `新しい主キー (${trace.other.primaryKey.join(", ")}) の順に並べる`,
    focus: { parts: ["collected"] },
  });
  load(trace, sorted, {
    path: visits("build-index", "bulk-load"),
    rules: [ruleRef("bulk-load-no-redo")],
  });
}

function load(trace: Trace, rows: readonly Row[], shown: Omit<Parameters<Trace["show"]>[0], "focus">): void {
  const other = { ...trace.other, rows };
  trace.set({ other });
  trace.show({ ...shown, focus: { at: "other", rows: rows.map((row) => idOf(other, row)) } });
}

function finish(trace: Trace): void {
  trace.set({ collected: undefined });
  trace.show({
    path: visits("build-index", "flush-pages", "is-mark-skipped:no", "write-load-mark"),
    rules: [ruleRef("flush-before-apply")],
    focus: { at: "other" },
  });
  trace.show({
    path: visits("inplace", "write-row-log", "apply-row-log"),
    note: "行ログは空なので、適用するものは無い",
  });
  trace.show({
    path: visits("inplace", "instruct-commit", "apply-rest"),
    note: "コミットの段でも、残りの行ログは無い",
    rules: [ruleRef("inplace-phases")],
  });
  trace.set({ log: ["古いテーブルの動的メタデータの控えの削除"] });
  trace.show({
    path: visits("inplace", "write-ddl-log"),
    rules: [ruleRef("inplace-ddl-log", "rows.2")],
    focus: { parts: ["log"] },
  });
  swap(trace);
  trace.show({
    path: visits("inplace", "is-rebuilt:yes", "swap-tables"),
    rules: [ruleRef("commit-rebuild")],
    focus: { parts: ["name"] },
  });
  dropOld(trace);
  trace.show({
    path: visits("inplace", "drop-old-table"),
    note: "ファイルは、コミットするまで消さない。消すことを、コミットしたら行う操作として記録する",
    rules: [ruleRef("commit-rebuild")],
    focus: { at: "old", parts: ["log"] },
  });
}

/** Fills a new table from the clustered index, and puts it in the place of the old one. */
export function rebuild(trace: Trace): string {
  const { table } = trace.server;
  const to = newTable(table, trace.statement.changes);
  if (maxRecord(to) > ROW_LIMIT)
    return failBySize(trace, to, visits("inplace", "instruct-prepare", "is-rebuild:yes", "create-new-table"));
  prepare(trace, to);
  build(trace, table);
  finish(trace);
  commit(trace);
  return "すべての行を新しいテーブルに入れ、元のテーブルと入れ替えた";
}
