import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import {
  type Definition,
  type Kind,
  type LogRecord,
  recordsOf,
  replayedOf,
  type Server,
  type Statement,
} from "../server";
import { applyNewest, removeRecord } from "./replay";
import { statementText, stepsOf } from "./statement";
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

/**
 * What a replay would do to the DDL that the other thread has in progress, if it did not keep to the records of its
 * thread. It would take a record that no transaction has deleted, even one whose insertion is not committed.
 */
function withoutThread({ log, other: { thread, phase, ddl } }: Server): string | undefined {
  const record = log.findLast((one) => one.thread === thread && one.pending !== "deleted");
  if (phase !== "ddl" || ddl === undefined || record === undefined) return undefined;
  const uncommitted = `コミットしていない ${statementText(ddl.statement)} の`;
  const ofDrop = ddl.statement.kind === "drop";
  const harms: Partial<Record<Kind, string>> = {
    "B+Tree の解放": "作ったばかりの B+Tree を解放することになる",
    内部形式の破棄: "作ったばかりの内部形式を破棄することになる",
    ...(ofDrop ? { ファイルの削除: `${uncommitted}ファイルを消すことになる` } : {}),
    動的メタデータの控えの削除: `${uncommitted}テーブルの行を、動的メタデータの控えから消すことになる`,
  };
  const harm = harms[record.kind] ?? "記録が消えて、DDL がロールバックしても操作を取り消せなくなる";
  return `スレッドの ID で絞らなければ、記録 ${record.id} (${record.kind}) も再生し、${harm}`;
}

/** Which records the replay after the end of a DDL takes, when the log has those of another thread too. */
function chosenRecords(server: Server): string | undefined {
  const { thread, other } = server;
  const own = recordsOf(server, thread).length;
  const kept = recordsOf(server, other.thread).length;
  if (own > 0 && kept === 0) return undefined;
  const chosen =
    own === 0
      ? "この DDL のスレッドの記録が無いので、何も再生しない"
      : `スレッドの ID が ${thread} の記録 ${own} 件だけを探して再生する。スレッド ${other.thread} の記録 ${kept} 件は、再生しない`;
  return [chosen, withoutThread(server)].filter((one) => one !== undefined).join("。");
}

/** Ends the transaction of the DDL, after which the server asks for the replay. */
export function finish(trace: Trace, isCommitted: boolean): string {
  const { ddl } = trace;
  const { statement, table } = ddl;
  const { log: all, definitions, thread, other } = trace.server;
  const before = recordsOf(trace.server, thread);
  const isAsked = statement.kind === "drop" && isDone(trace.server);
  const log = settled(before, isCommitted);
  const way = before.length > 0 ? [wayOf(statement)] : [];
  trace.set({
    log: all.flatMap((record) => (record.thread === thread ? log.filter(({ id }) => id === record.id) : [record])),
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
    note: chosenRecords(trace.server),
    rules: [
      { rule: "replay-after-commit" },
      ...(recordsOf(trace.server, other.thread).length > 0 ? [{ rule: "log-keys" }] : []),
      ...(isUndone ? [{ rule: "create-rollback" }] : []),
    ],
  });
  return isLeft ? `再生する記録は ${log.length} 件` : "DDL の処理が終わった";
}

/** Replays the newest record. The last one that the replay takes ends it. */
export function replay(trace: Trace): string {
  removeRecord(trace, applyNewest(trace));
  const { phase, ddl } = trace.server;
  const left = replayedOf(trace.server).length;
  if (left > 0) return `再生する記録は、あと ${left} 件`;
  trace.setLast({ phase: "idle", ddl: undefined, result: ddl?.end === "committed" ? "成功" : undefined });
  if (phase !== "starting") return "DDL の処理が終わった";
  trace.show({ path: visits("startup", "start-background") });
  return "起動が終わった";
}

export function crash(trace: Trace): string {
  const { other } = trace.server;
  trace.set({ phase: "stopped", formats: [], result: undefined, other: { ...other, result: undefined } });
  trace.show({
    text: "サーバーがクラッシュする",
    note: "メモリの内部形式は消える。ファイル、定義、DDL ログは、ディスクに残る",
  });
  return "サーバーは止まっている";
}

/** Rolls back the DDL of each thread that the crash left, and gets to the replay. */
export function start(trace: Trace): string {
  const { log: before, thread, ddl, other } = trace.server;
  const left = [{ thread, ddl }, other].flatMap((one) =>
    one.ddl === undefined || one.ddl.end !== undefined ? [] : [{ thread: one.thread, statement: one.ddl.statement }],
  );
  const isLeft = left.length > 0;
  const ways = left.filter((one) => recordsOf(trace.server, one.thread).length > 0).map((one) => wayOf(one.statement));
  const isOneWay = ways.every(({ part }) => part === ways[0].part);
  const log = settled(before, false);
  trace.set({ phase: "starting", log, ddl: undefined, other: { thread: other.thread, phase: "idle" } });
  trace.show({
    path: visits("startup", "instruct-dictionary-recovery", "rollback-dictionary"),
    note: isLeft
      ? `進行中だった${left.length > 1 ? ` ${left.length} つの` : ""} DDL のトランザクションを戻す`
      : "進行中だった DDL のトランザクションは無い",
    rules: [
      ...(isLeft ? [{ rule: "rollback-dictionary-first" }] : []),
      ...(isOneWay ? ways.slice(0, 1) : [{ rule: "write-by-operation" }]),
    ],
    focus: { records: log.filter((record) => left.some((one) => one.thread === record.thread)).map(({ id }) => id) },
  });
  const isEmpty = log.length === 0;
  const isOfBoth = new Set(log.map((record) => record.thread)).size > 1;
  trace.show({
    path: visits("startup", "instruct-post-recovery", "replay-ddl"),
    note: isEmpty
      ? "DDL ログに記録が無いので、何も再生しない"
      : `残っている ${log.length} 件を、${isOfBoth ? "どのスレッドの記録かによらず、" : ""}すべて再生する`,
    rules: [{ rule: "replay-ddl-first" }, { rule: "replay-at-startup" }],
  });
  if (!isEmpty) return `再生する記録は ${log.length} 件`;
  trace.set({ phase: "idle" });
  trace.show({ path: visits("startup", "start-background") });
  return "起動が終わった";
}
