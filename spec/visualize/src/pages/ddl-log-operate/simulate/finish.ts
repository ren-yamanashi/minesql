import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import type { Definition, LogRecord, Server, Statement } from "../server";
import { applyNewest, removeRecord } from "./replay";
import { stepsOf } from "./statement";
import type { Trace } from "./trace";

/** Whether the storage engine has done every step of the DDL that is in progress. */
export const isDone = ({ ddl }: Server): boolean => ddl !== undefined && ddl.done === stepsOf(ddl.statement).length;

/** Settles what the transaction of the DDL did to the records. */
const settled = (log: readonly LogRecord[], isCommitted: boolean): LogRecord[] =>
  log
    .filter(({ pending }) => pending !== (isCommitted ? "deleted" : "inserted"))
    .map((record) => ({ ...record, pending: undefined }));

function changed(definitions: readonly Definition[], statement: Statement, table: number): Definition[] {
  const others = definitions.filter((one) => one.table !== table);
  if (statement.kind === "drop") return others;
  return [...others, { table, name: statement.kind === "rename" ? statement.to : statement.name }];
}

const wayOf = (statement: Statement): RuleRef => ({
  rule: "write-by-operation",
  part: `rows.${statement.kind === "drop" ? 1 : 2}`,
});

/** Ends the transaction of the DDL, after which the server asks for the replay. */
export function finish(trace: Trace, isCommitted: boolean): string {
  const { ddl } = trace;
  const { statement, table } = ddl;
  const { log: before, definitions } = trace.server;
  const isAsked = statement.kind === "drop" && isDone(trace.server);
  const log = settled(before, isCommitted);
  const way = before.length > 0 ? [wayOf(statement)] : [];
  trace.set({
    log,
    definitions: isCommitted ? changed(definitions, statement, table) : definitions,
    ddl: { ...ddl, end: isCommitted ? "committed" : "rolled back" },
  });
  const left = log.length === 0 ? "DDL ログに、この DDL の記録は残らない" : `DDL ログに、記録が ${log.length} 件残る`;
  trace.show({
    path: isAsked ? visits("drop-table", `is-committed:${isCommitted ? "yes" : "no"}`) : [],
    text: isCommitted ? "DDL のトランザクションをコミットする" : "DDL のトランザクションをロールバックする",
    note: isCommitted ? `定義の変更と、DDL ログの変更を、まとめて確定する。${left}` : left,
    rules: isCommitted ? [{ rule: "transaction-sync" }, ...way] : way,
    focus: { records: log.map(({ id }) => id), definitions: isCommitted ? [table] : [] },
  });
  const isLeft = log.length > 0;
  trace.set({
    phase: isLeft ? "replaying" : "idle",
    ddl: isLeft ? trace.ddl : undefined,
    result: isCommitted && !isLeft ? "成功" : undefined,
  });
  const isUndone = !isCommitted && statement.kind === "create" && isLeft;
  trace.show({
    text: "サーバーが、ストレージエンジンに再生を指示する",
    note: isLeft ? undefined : "この DDL のスレッドの記録が無いので、何も再生しない",
    rules: [{ rule: "replay-after-commit" }, ...(isUndone ? [{ rule: "create-rollback" }] : [])],
  });
  return isLeft ? `再生する記録は ${log.length} 件` : "DDL の処理が終わった";
}

/** Replays the newest record. The one that empties the log ends the replay. */
export function replay(trace: Trace): string {
  removeRecord(trace, applyNewest(trace));
  const { log, phase, ddl } = trace.server;
  if (log.length > 0) return `再生する記録は、あと ${log.length} 件`;
  trace.setLast({ phase: "idle", ddl: undefined, result: ddl?.end === "committed" ? "成功" : undefined });
  if (phase !== "starting") return "DDL の処理が終わった";
  trace.show({ path: visits("startup", "start-background") });
  return "起動が終わった";
}

export function crash(trace: Trace): string {
  trace.set({ phase: "stopped", formats: [], result: undefined });
  trace.show({
    text: "サーバーがクラッシュする",
    note: "メモリの内部形式は消える。ファイル、定義、DDL ログは、ディスクに残る",
  });
  return "サーバーは止まっている";
}

/** Rolls back the DDL that the crash left, and gets to the replay. */
export function start(trace: Trace): string {
  const { log: before, ddl } = trace.server;
  const isLeft = ddl !== undefined && ddl.end === undefined;
  const log = settled(before, false);
  trace.set({ phase: "starting", log, ddl: undefined });
  trace.show({
    path: visits("startup", "instruct-dictionary-recovery", "rollback-dictionary"),
    note: isLeft ? "進行中だった DDL のトランザクションを戻す" : "進行中だった DDL のトランザクションは無い",
    rules: isLeft ? [{ rule: "rollback-dictionary-first" }, ...(before.length > 0 ? [wayOf(ddl.statement)] : [])] : [],
    focus: { records: isLeft ? log.map(({ id }) => id) : [] },
  });
  const isEmpty = log.length === 0;
  trace.show({
    path: visits("startup", "instruct-post-recovery", "replay-ddl"),
    note: isEmpty ? "DDL ログに記録が無いので、何も再生しない" : `残っている ${log.length} 件を、すべて再生する`,
    rules: [{ rule: "replay-ddl-first" }, { rule: "replay-at-startup" }],
  });
  if (!isEmpty) return `再生する記録は ${log.length} 件`;
  trace.set({ phase: "idle" });
  trace.show({ path: visits("startup", "start-background") });
  return "起動が終わった";
}
