import { MAX_KEY, MAX_RECORDS, type Name, NAMES, WAIT_LIMIT } from "../scale";
import { type Level, recordOf, type Server, type Statement, waitingNames } from "../server";
import { commit, purge, rollBack } from "./finish";
import { goRound } from "./round";
import { goOn, runStatement } from "./statement";
import { type Frame, Trace } from "./trace";

export type Operation =
  | { by: Name; kind: "begin"; level: Level }
  | { by: Name; kind: "statement"; statement: Statement }
  | { by: Name; kind: "continue" }
  | { by: Name; kind: "commit" }
  | { by: Name; kind: "rollback" }
  | { kind: "round" }
  | { kind: "advance" }
  | { kind: "purge"; key: number };

export function statementText(statement: Statement): string {
  if (statement.kind === "update") return `レコード ${statement.key} を更新する`;
  if (statement.kind === "delete") return `レコード ${statement.key} を削除する`;
  if (statement.kind === "insert") return `レコード ${statement.key} を挿入する`;
  const { from, to, mode } = statement;
  const keys = from === to ? `レコード ${from}` : `${from} から ${to} までの範囲`;
  return `${keys} を ${mode === "S" ? "FOR SHARE" : "FOR UPDATE"} で読む`;
}

/** What the operation is called where "ときの処理" follows. */
export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "begin":
      return `${operation.by} が、${operation.level} で始める`;
    case "statement":
      return `${operation.by} が、${statementText(operation.statement)}`;
    case "continue":
      return `${operation.by} が、待ちの終わったステートメントの続きを進める`;
    case "commit":
      return `${operation.by} をコミットする`;
    case "rollback":
      return `${operation.by} のトランザクション全体を戻す`;
    case "round":
      return "バックグラウンドスレッドを 1 周させる";
    case "advance":
      return "待ちの上限まで時刻を進める";
    case "purge":
      return `レコード ${operation.key} をパージで消す`;
  }
}

const isKey = (key: number): boolean => Number.isInteger(key) && key >= 1 && key <= MAX_KEY;

/** Whether the page has room for one more record, with the ones that the stopped insertions will add. */
function hasRoom({ records, transactions }: Server, key: number): boolean {
  const stopped = NAMES.flatMap((name) => {
    const statement = transactions[name]?.paused?.statement;
    return statement?.kind === "insert" ? [statement.key] : [];
  });
  return new Set([...records.map((record) => record.key), ...stopped, key]).size <= MAX_RECORDS;
}

function canRunStatement(server: Server, statement: Statement): boolean {
  if (statement.kind === "read") return isKey(statement.from) && isKey(statement.to) && statement.from <= statement.to;
  return isKey(statement.key) && (statement.kind !== "insert" || hasRoom(server, statement.key));
}

const longestWait = (server: Server): number =>
  Math.max(...waitingNames(server).map((name) => server.clock - server.transactions[name]!.wait!.since));

export function canRun(server: Server, operation: Operation): boolean {
  if (operation.kind === "round") return waitingNames(server).length > 0;
  if (operation.kind === "advance") return waitingNames(server).length > 0 && longestWait(server) < WAIT_LIMIT;
  if (operation.kind === "purge") {
    const record = recordOf(server, operation.key);
    return record?.isDeleted === true && !NAMES.some((name) => server.transactions[name]?.id === record.by);
  }
  const transaction = server.transactions[operation.by];
  if (operation.kind === "begin") return transaction === undefined;
  if (transaction === undefined || transaction.wait !== undefined) return false;
  if (operation.kind === "continue") return transaction.paused !== undefined;
  if (transaction.paused !== undefined) return false;
  return operation.kind !== "statement" || canRunStatement(server, operation.statement);
}

function begin(trace: Trace, name: Name, level: Level): void {
  const { nextId, transactions } = trace.server;
  const transaction = { id: nextId, level, undo: [], weight: 0, isChecking: false };
  trace.server = { ...trace.server, nextId: nextId + 1, transactions: { ...transactions, [name]: transaction } };
  trace.show({
    text: `${name} のトランザクションを始める`,
    note: `トランザクション ID は ${nextId}、分離レベルは ${level}`,
    rules: [{ rule: "weight-before-publish" }],
    focus: { names: [name] },
  });
  trace.end(`${name} は、行ロックをまだ持たない`);
}

/** Moves the time so that the next round finds the wait that began first over the limit. */
function advance(trace: Trace): void {
  const seconds = WAIT_LIMIT - longestWait(trace.server);
  trace.server = { ...trace.server, clock: trace.server.clock + seconds };
  const names = waitingNames(trace.server);
  trace.show({
    text: `時刻を ${seconds} 秒進める`,
    note: `最も長い待ちは ${longestWait(trace.server)} 秒で、上限の ${WAIT_LIMIT} 秒をまだ越えていない`,
    rules: [{ rule: "lock-config", part: "rows.1" }],
    focus: { names },
  });
  trace.end("次にバックグラウンドスレッドを 1 周させると、上限を越えた待ちが見つかる");
}

export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const trace = new Trace(server);
  if (operation.kind === "begin") begin(trace, operation.by, operation.level);
  if (operation.kind === "statement") runStatement(trace, operation.by, operation.statement);
  if (operation.kind === "continue") goOn(trace, operation.by);
  if (operation.kind === "commit") commit(trace, operation.by);
  if (operation.kind === "rollback") rollBack(trace, operation.by);
  if (operation.kind === "round") goRound(trace);
  if (operation.kind === "advance") advance(trace);
  if (operation.kind === "purge") purge(trace, operation.key);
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
  operations.reduce((now, operation) => run(now, operation).at(-1)?.server ?? now, server);
