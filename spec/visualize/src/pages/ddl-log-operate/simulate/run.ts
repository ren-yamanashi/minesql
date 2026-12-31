import {
  COLUMN_LIMIT,
  definitionOf,
  fileName,
  type Name,
  type Server,
  type Session,
  type Statement,
  type Thread,
  undeletedOf,
} from "../server";
import { crash, finish, isDone, replay, start } from "./finish";
import { applyNewest } from "./replay";
import { deleteInserted, isOverColumnLimit, statementText, stepsOf } from "./statement";
import { type Frame, Trace } from "./trace";

export type Operation =
  | { kind: "begin"; statement: Statement }
  | { kind: "fail next delete"; isOn: boolean }
  /** Has the operations after it go to the other thread. */
  | { kind: "switch"; thread: Thread }
  /** Goes on with the DDL up to a record that another transaction inserted, which the DDL is yet to delete. */
  | { kind: "advance to record" }
  | { kind: "advance" | "commit" | "roll back" | "replay" | "replay and crash" | "crash" | "start" };

export function operationText(operation: Operation): string {
  if (operation.kind === "begin") return `${statementText(operation.statement)} を始める`;
  if (operation.kind === "fail next delete")
    return operation.isOn ? "次のファイルの削除を失敗させる" : "次のファイルの削除を失敗させない";
  if (operation.kind === "switch") return `スレッド ${operation.thread} に移る`;
  return {
    "advance to record": "DDL を進め、記録を消す前で止める",
    advance: "DDL を 1 ステップ進める",
    commit: "DDL をコミットする",
    "roll back": "DDL をロールバックする",
    replay: "記録を 1 件再生する",
    "replay and crash": "記録を 1 件再生し、消す前にクラッシュする",
    crash: "クラッシュする",
    start: "サーバーを起動する",
  }[operation.kind];
}

/** Whether a file that the replay failed to delete still has the name, which no other file can take. */
const isFileLeft = ({ files }: Server, name: Name): boolean =>
  files.some((file) => file.isLeft === true && file.name === fileName(name));

const namesOf = (statement: Statement): Name[] =>
  statement.kind === "rename" ? [statement.name, statement.to] : [statement.name];

/** Whether the DDL of the other thread is on a table of the name. */
const isTaken = ({ other: { ddl } }: Server, name: Name): boolean =>
  ddl !== undefined && namesOf(ddl.statement).includes(name);

function canBegin(server: Server, statement: Statement): boolean {
  if (server.phase !== "idle" || namesOf(statement).some((name) => isTaken(server, name))) return false;
  const isThere = definitionOf(server, statement.name) !== undefined;
  if (statement.kind === "create") return !isThere && !isFileLeft(server, statement.name);
  if (statement.kind === "drop") return isThere;
  return isThere && definitionOf(server, statement.to) === undefined && !isFileLeft(server, statement.to);
}

/** Whether the next step of the DDL has another transaction insert a record. */
function canStopAtRecord(server: Server): boolean {
  if (server.phase !== "ddl" || isDone(server) || undeletedOf(server, server) !== undefined) return false;
  const trace = new Trace(server);
  stepsOf(trace.ddl.statement)[trace.ddl.done](trace);
  return undeletedOf(trace.server, trace.server) !== undefined;
}

export function canRun(server: Server, operation: Operation): boolean {
  const { phase } = server;
  switch (operation.kind) {
    case "begin":
      return canBegin(server, operation.statement);
    case "fail next delete":
      return server.failsNextDelete !== operation.isOn;
    case "switch":
      return operation.thread !== server.thread && phase !== "stopped" && phase !== "starting";
    case "advance to record":
      return canStopAtRecord(server);
    case "advance":
      return phase === "ddl" && !isDone(server);
    case "commit":
      return phase === "ddl" && isDone(server);
    case "roll back":
      return phase === "ddl";
    case "replay":
    case "replay and crash":
      return phase === "replaying" || phase === "starting";
    case "crash":
      return phase !== "stopped";
    case "start":
      return phase === "stopped";
  }
}

/** Goes through the whole DDL, which the storage engine ends with an error before the first of its steps. */
function failOverColumnLimit(trace: Trace, statement: Statement): string {
  trace.set({ phase: "ddl", ddl: { statement, table: trace.server.nextTable, done: 0 }, result: undefined });
  trace.show({ text: "DDL のトランザクションを始める", rules: [{ rule: "transaction-start" }] });
  trace.show({
    text: "ストレージエンジンが、カラムの数を調べてエラーにする",
    note: `カラムの数が ${COLUMN_LIMIT + 1} で、上限の ${COLUMN_LIMIT} を超える。DDL ログの記録も、ファイルも、内部形式も作らない`,
    rules: [{ rule: "create-column-limit" }],
  });
  finish(trace, false);
  trace.setLast({ result: "エラー" });
  return `CREATE TABLE はエラーになり、テーブル ${statement.name} はできない`;
}

function begin(trace: Trace, statement: Statement): string {
  if (isOverColumnLimit(statement)) return failOverColumnLimit(trace, statement);
  const { nextTable, formats } = trace.server;
  const isNew = statement.kind === "create";
  const table = definitionOf(trace.server, statement.name)?.table ?? nextTable;
  if (!isNew && !formats.some((one) => one.table === table)) {
    trace.set({ formats: [...formats, { table, name: statement.name }] });
    trace.show({
      text: "テーブルの定義から、内部形式を組み立てる",
      note: `${statement.name} の内部形式がメモリに無いので、先に組み立てる`,
      focus: { formats: [table] },
    });
  }
  trace.set({
    phase: "ddl",
    ddl: { statement, table, done: 0 },
    nextTable: isNew ? nextTable + 1 : nextTable,
    result: undefined,
  });
  trace.show({
    text: "DDL のトランザクションを始める",
    note: isNew ? `${statement.name} のテーブル ID とテーブルスペース ID は ${table}` : undefined,
    rules: [{ rule: "transaction-start" }],
  });
  return "DDL のトランザクションが進行中";
}

function advance(trace: Trace, stopsAtRecord: boolean): string {
  const { ddl } = trace;
  const steps = stepsOf(ddl.statement);
  // A step that stopped at its record has only the deletion left
  if (undeletedOf(trace.server, trace.server) === undefined) steps[ddl.done](trace);
  const inserted = undeletedOf(trace.server, trace.server);
  if (stopsAtRecord && inserted !== undefined)
    return `記録 ${inserted.id} は、DDL のトランザクションがまだ消していない`;
  if (inserted !== undefined) deleteInserted(trace, inserted);
  trace.setLast({ ddl: { ...ddl, done: ddl.done + 1 } });
  const rest = steps.length - ddl.done - 1;
  return rest === 0 ? "ストレージエンジンの操作が終わり、コミットできる" : `残りは ${rest} ステップ`;
}

function switchThread(trace: Trace): string {
  const { thread, phase, ddl, result, other } = trace.server;
  // `canRun` lets no thread be left while the server is stopped or starting
  const left: Session = { thread, phase: phase as Session["phase"], ddl, result };
  trace.set({ thread: other.thread, phase: other.phase, ddl: other.ddl, result: other.result, other: left });
  trace.show({
    text: `スレッド ${other.thread} に移る`,
    note: ddl === undefined ? undefined : `スレッド ${thread} の ${statementText(ddl.statement)} は、ここで止めておく`,
  });
  return `ここからの操作は、スレッド ${other.thread} が行う`;
}

function failNextDelete(trace: Trace, isOn: boolean): string {
  trace.set({ failsNextDelete: isOn });
  trace.show({
    text: isOn ? "次のファイルの削除が失敗する状態にする" : "ファイルの削除が失敗しない状態に戻す",
    note: isOn ? "ファイルの削除の記録を次に再生するとき、1 回だけ失敗する" : undefined,
  });
  return isOn ? "次のファイルの削除は失敗する" : "次のファイルの削除は失敗しない";
}

/** What the operation does, up to what it leaves. */
function carryOut(trace: Trace, operation: Operation): string {
  switch (operation.kind) {
    case "begin":
      return begin(trace, operation.statement);
    case "fail next delete":
      return failNextDelete(trace, operation.isOn);
    case "switch":
      return switchThread(trace);
    case "advance to record":
      return advance(trace, true);
    case "advance":
      return advance(trace, false);
    case "commit":
    case "roll back":
      return finish(trace, operation.kind === "commit");
    case "replay":
      return replay(trace);
    case "replay and crash":
      applyNewest(trace);
      return crash(trace);
    case "crash":
      return crash(trace);
    case "start":
      return start(trace);
  }
}

/** The steps of one operation, or none when the server is not in a state for it. */
export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const trace = new Trace(server);
  return trace.end(carryOut(trace, operation));
}

/** The steps of several operations as those of one, of which only the last leaves a result. */
export function runAll(server: Server, operations: readonly Operation[]): Frame[] {
  const frames: Frame[] = [];
  for (const operation of operations) frames.push(...run(frames.at(-1)?.server ?? server, operation));
  return frames.map((frame, at) => (at === frames.length - 1 ? frame : { ...frame, result: undefined }));
}

export const after = (server: Server, operations: readonly Operation[]): Server =>
  runAll(server, operations).at(-1)?.server ?? server;
