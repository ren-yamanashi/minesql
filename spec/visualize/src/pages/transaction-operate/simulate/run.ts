import { MAX_RECORDS, type Name, NAMES, OWN_ROWS, SHARED } from "../scale";
import { type Begin, BEGINS, isEnding, type Server, type Statement, type Transaction } from "../server";
import { advanceEnd, beginEnd } from "./finish";
import { leaveQueue, makesDeadlock } from "./lock";
import { restart } from "./restart";
import { rollBackStatement } from "./rollback";
import { enterBegin } from "./start";
import { goOn, runStatement } from "./statement";
import { type Frame, Trace } from "./trace";

export type Operation =
  | { by: Name; kind: Begin }
  | { by: Name; kind: "statement"; statement: Statement }
  | { by: Name; kind: "continue" }
  | { by: Name; kind: "end-statement" }
  | { by: Name; kind: "undo-statement" }
  /** The wait for the row lock goes past its limit. */
  | { by: Name; kind: "timeout" }
  /** The connection of the session is lost. */
  | { by: Name; kind: "disconnect" }
  /** One step of the end of the transaction, which the first one begins. */
  | { by: Name; kind: "commit" }
  | { by: Name; kind: "rollback" }
  /** The server crashes and starts again. */
  | { kind: "restart" };

function statementText(statement: Statement): string {
  if (statement.kind === "update") return `行 ${statement.row} を更新する`;
  if (statement.kind === "insert") return `行 ${statement.row} を挿入する`;
  const how = { S: "FOR SHARE で", X: "FOR UPDATE で" };
  return `行 ${statement.row} を${statement.mode === undefined ? "ロックなしで" : ` ${how[statement.mode]}`}読む`;
}

/** What the operation is called where "ときの処理" follows. */
export function operationText(operation: Operation): string {
  if (operation.kind === "restart") return "クラッシュして起動する";
  const { by } = operation;
  switch (operation.kind) {
    case "begin":
    case "begin-with-snapshot":
      return `${by} が ${BEGINS[operation.kind]} をする`;
    case "statement":
      return `${by} が、${statementText(operation.statement)}`;
    case "continue":
      return `${by} が、待ちの終わったステートメントの続きを進める`;
    case "end-statement":
      return `${by} のステートメントを終える`;
    case "undo-statement":
      return `${by} の今のステートメントだけを戻す`;
    case "timeout":
      return `${by} のロック待ちがタイムアウトする`;
    case "disconnect":
      return `${by} の接続が切れる`;
    case "commit":
      return `${by} のコミットを 1 ステップ進める`;
    case "rollback":
      return `${by} のトランザクション全体のロールバックを 1 ステップ進める`;
  }
}

function canRunStatement(server: Server, name: Name, statement: Statement): boolean {
  const { undo } = server.transactions[name];
  const { row, kind } = statement;
  if (kind !== "read" && undo.length >= MAX_RECORDS) return false;
  if (kind === "insert") return row === server.nextRow;
  if (row !== SHARED && row !== OWN_ROWS[name]) return false;
  const mode = kind === "read" ? statement.mode : "X";
  return mode === undefined || !makesDeadlock(server, name, { row, mode });
}

/** Whether the session has no transaction, and no step of an end left, which a crash would cut short. */
const isIdle = (transaction: Transaction): boolean => transaction.state === "not-started" && !isEnding(transaction);

export function canRun(server: Server, operation: Operation): boolean {
  if (operation.kind === "restart") return NAMES.map((name) => server.transactions[name]).every(isIdle);
  const { by, kind } = operation;
  const transaction = server.transactions[by];
  const { state, isInBegin, statement, wait, ending } = transaction;
  if (isEnding(transaction)) return kind === ending?.kind;
  if (kind === "continue") return wait === "granted";
  if (kind === "timeout") return wait === "waiting";
  if (wait !== undefined) return false;
  const isActive = state === "active";
  if (kind === "disconnect") return isActive;
  if (kind === "begin" || kind === "begin-with-snapshot")
    return isActive ? isInBegin && statement === undefined : !isInBegin;
  if (kind === "statement") return statement === undefined && canRunStatement(server, by, operation.statement);
  if (kind === "end-statement" || kind === "undo-statement") return statement !== undefined;
  return isActive && isInBegin && (kind === "rollback" || statement === undefined);
}

/** Puts the session in a BEGIN, or begins the commit of the transaction in progress, which comes before it. */
function receiveBegin(trace: Trace, name: Name, kind: Begin): void {
  if (trace.of(name).state !== "active") {
    enterBegin(trace, name, kind);
    return;
  }
  trace.set(name, { ending: { ...beginEnd(trace, name, "commit"), begin: kind } });
  trace.show({
    text: `${BEGINS[kind]} を受け取り、進行中のトランザクションのコミットを始める`,
    note: `進行中のトランザクションがあるので、${BEGINS[kind]} の前にコミットする`,
    rules: [{ rule: "begin-commits-previous" }],
    focus: { names: [name], endings: [name] },
  });
  trace.end(`${name} のコミットを、1 ステップずつ進められる。最後のステップに続けて、${BEGINS[kind]} の処理をする`);
}

/** Records where the next statement begins, or begins the commit outside a BEGIN. */
function endStatement(trace: Trace, name: Name): void {
  const { isInBegin, next } = trace.of(name);
  if (isInBegin) {
    trace.set(name, { statement: undefined, savepoint: next });
    trace.show({
      text: "ステートメントが終わった通知を受け、セーブポイントを記録する",
      note: `BEGIN の中なので、今の undo ログレコードの番号 ${next} を、次のステートメントの開始時点のセーブポイントにする`,
      rules: [{ rule: "commit-instruction" }, { rule: "record-savepoint" }, { rule: "statement-savepoint-only" }],
      focus: { names: [name] },
    });
    trace.end(`${name} の次のステートメントの開始時点は、undo ログレコードの番号 ${next}`);
    return;
  }
  beginEnd(trace, name, "commit");
  trace.show({
    text: "ステートメントが終わった通知を受け、コミットを始める",
    note: "BEGIN の外なので、ステートメントの終わりがそのままコミットになる",
    rules: [{ rule: "commit-instruction" }, { rule: "commit-at-statement-end" }],
    focus: { names: [name], endings: [name] },
  });
  trace.end(`${name} のコミットを、1 ステップずつ進められる`);
}

/** Undoes the statement that has not ended, which is the whole transaction outside a BEGIN. */
function undoStatement(trace: Trace, name: Name): void {
  if (trace.of(name).isInBegin) {
    rollBackStatement(trace, name);
    const hasRowLock = trace.of(name).locks.some(({ kind }) => kind !== "implicit");
    trace.end(`${name} は進行中のまま${hasRowLock ? "、行ロックも持ち続ける" : ""}`);
    return;
  }
  beginEnd(trace, name, "rollback");
  trace.show({
    text: "ステートメントのロールバックの指示を受け、トランザクション全体のロールバックを始める",
    note: "BEGIN の外なので、ステートメントのロールバックがトランザクション全体のロールバックになる",
    rules: [{ rule: "rollback-instruction" }, { rule: "statement-rollback-outside-begin" }],
    focus: { names: [name], endings: [name] },
  });
  trace.end(`${name} のロールバックを、1 ステップずつ進められる`);
}

/** The row of `rollback-range` for a lock wait timeout. */
const TIMEOUT_ROW = "rows.2";

/** Ends the wait for the row lock, and undoes the statement that waited. */
function timeOut(trace: Trace, name: Name): void {
  const granted = leaveQueue(trace, name);
  const waited = granted.length === 0 ? "" : `${granted.join("、")} の待ちが終わり、続きを進められる。`;
  trace.show({
    text: `行 ${SHARED} のレコードロックの待ちを打ち切る`,
    note: `待つ時間が上限を越えたので、待っている行ロックを待機キューから外す。${waited}既定では、待っていたステートメントだけを戻す`,
    rules: [{ rule: "rollback-range", part: TIMEOUT_ROW }, { rule: "timeout-rollback-config" }],
    focus: { names: [name, ...granted] },
  });
  undoStatement(trace, name);
}

/** Begins the rollback of the whole transaction, which the lost connection calls for. */
function disconnect(trace: Trace, name: Name): void {
  beginEnd(trace, name, "rollback");
  trace.show({
    text: "接続が切れ、トランザクション全体のロールバックを始める",
    note: "進行中のトランザクションがあるので、ステートメントの途中でも全体を戻す",
    rules: [{ rule: "rollback-on-disconnect" }],
    focus: { names: [name], endings: [name] },
  });
  trace.end(`${name} のロールバックを、1 ステップずつ進められる`);
}

export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const trace = new Trace(server);
  if (operation.kind === "restart") {
    restart(trace);
    return trace.frames;
  }
  const { by } = operation;
  if (operation.kind === "begin" || operation.kind === "begin-with-snapshot") receiveBegin(trace, by, operation.kind);
  if (operation.kind === "statement") runStatement(trace, by, operation.statement);
  if (operation.kind === "continue") goOn(trace, by);
  if (operation.kind === "end-statement") endStatement(trace, by);
  if (operation.kind === "undo-statement") undoStatement(trace, by);
  if (operation.kind === "timeout") timeOut(trace, by);
  if (operation.kind === "disconnect") disconnect(trace, by);
  if (operation.kind === "commit" || operation.kind === "rollback") advanceEnd(trace, by, operation.kind);
  return trace.frames;
}

/** The steps of the operations, one operation after another. */
export function runAll(server: Server, operations: readonly Operation[]): Frame[] {
  const frames: Frame[] = [];
  for (const operation of operations) frames.push(...run(frames.at(-1)?.server ?? server, operation));
  return frames;
}

/** The server that a list of operations leaves. */
export const after = (server: Server, operations: readonly Operation[]): Server =>
  runAll(server, operations).at(-1)?.server ?? server;
