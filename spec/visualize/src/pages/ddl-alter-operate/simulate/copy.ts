import { visits } from "../../operate/simulate/trace";
import { PARENTS, ROW_LIMIT } from "../scale";
import {
  byPrimaryKey,
  columnOf,
  idColumn,
  idOf,
  maxRecord,
  NEW_NAME,
  type Row,
  type Table,
  valueOf,
  valueText,
} from "../server";
import { convert, newTable } from "./definition";
import { commit, dropOld, swap } from "./finish";
import { failBySize } from "./rebuild";
import { ruleRef, type Trace } from "./trace";

/** The column of an added foreign key whose value no row of `p` has, with the value. */
function orphanIn(trace: Trace, row: Row): string | undefined {
  const names = trace.statement.changes.flatMap((change) => (change.kind === "add foreign key" ? [change.column] : []));
  const wrong = names.find((name) => !PARENTS.includes(Number(valueOf(row, columnOf(trace.other, name)).value)));
  if (wrong === undefined) return undefined;
  return `${wrong} の値の ${valueText(valueOf(row, columnOf(trace.other, wrong)).value)}`;
}

function fail(trace: Trace, id: number, orphan: string): string {
  trace.setStatement({ error: "外部キーの参照先に無い値がある" });
  trace.show({
    text: `${idColumn(trace.other).name} が ${id} の行を、中間テーブルに挿入できずに止まる`,
    note: `${orphan} を id に持つ行が、参照先の p に無い`,
    rules: [ruleRef("alter-method", "rows.10")],
    focus: { at: "table", rows: [id] },
  });
  trace.set({ other: undefined, isMarked: undefined });
  trace.show({
    text: "DDL をロールバックし、中間テーブルを消す",
    note: "元のテーブルには、まだ何もしていない",
    rules: [ruleRef("create-rollback")],
    focus: { at: "table" },
  });
  return "エラー: 外部キーの参照先に無い値がある。テーブルは変わらない";
}

/** Inserts the rows into the intermediate table, and returns the result of the statement when one of them fails. */
function copyRows(trace: Trace, from: Table): string | undefined {
  const { changes } = trace.statement;
  const isChecked = changes.some(({ kind }) => kind === "add foreign key");
  const path = visits("copy", "copy-rows");
  if (from.rows.length === 0) trace.show({ path, note: "行が無いので、挿入するものは無い" });
  for (const [at, source] of from.rows.entries()) {
    const { row, defaults } = convert(source, from, trace.other, changes);
    const id = idOf(trace.other, row);
    const orphan = orphanIn(trace, row);
    if (orphan !== undefined) return fail(trace, id, orphan);
    trace.set({ other: { ...trace.other, rows: [...trace.other.rows, row].toSorted(byPrimaryKey(trace.other)) } });
    trace.show({
      // The flow has one step for all the rows
      path: at === 0 ? path : [],
      text: `${idColumn(trace.other).name} が ${id} の行を、中間テーブルに挿入する`,
      note: defaults.length > 0 ? `${defaults.join("、")} の値は無いので、控えた既定値を使う` : undefined,
      rules: [
        ruleRef("copy-insert"),
        ...(defaults.length > 0 ? [ruleRef("read-old-record")] : []),
        ...(isChecked ? [ruleRef("alter-method", "rows.10")] : []),
      ],
      focus: { at: "other", rows: [id] },
    });
  }
  return undefined;
}

/** Inserts every row into an intermediate table, and puts it in the place of the original. */
export function copy(trace: Trace): string {
  const { table } = trace.server;
  const to = newTable(table, trace.statement.changes);
  const create = visits("copy", "create-intermediate-table");
  if (maxRecord(to) > ROW_LIMIT) return failBySize(trace, to, create);
  trace.set({ other: to });
  trace.show({
    path: create,
    note: `${NEW_NAME} は、変更した後の定義を持つ。行はまだ無い。ストレージエンジンは、テーブルの作成の流れで作る`,
    rules: [ruleRef("rebuilt-row-version")],
    focus: { at: "other", parts: ["row version", "name"] },
  });
  trace.set({ isMarked: true });
  trace.show({
    path: visits("copy", "set-mark"),
    note: "サーバーが、ストレージエンジンに知らせる",
    rules: [ruleRef("set-copy-mark")],
    focus: { at: "other", parts: ["mark"] },
  });
  const failure = copyRows(trace, table);
  if (failure !== undefined) return failure;
  trace.set({ isMarked: false });
  trace.show({
    path: visits("copy", "clear-mark"),
    note: "サーバーが、ストレージエンジンに知らせる",
    rules: [ruleRef("clear-copy-mark")],
    focus: { at: "other", parts: ["mark"] },
  });
  swap(trace);
  trace.set({ isMarked: undefined });
  trace.show({
    path: visits("copy", "swap-tables"),
    note: "ストレージエンジンは、名前の変更ごとに、テーブルの名前の変更の流れで変える",
    focus: { parts: ["name"] },
  });
  dropOld(trace);
  trace.show({
    path: visits("copy", "drop-original-table"),
    note: "ストレージエンジンは、テーブルの削除の流れで削除する。ファイルは、コミットするまで消さない。消すことを、コミットしたら行う操作として記録する",
    focus: { at: "old", parts: ["log"] },
  });
  commit(trace);
  return "すべての行を中間テーブルにコピーし、元のテーブルと入れ替えた";
}
