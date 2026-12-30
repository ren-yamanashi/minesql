import { LOG_PAGES, type SessionId } from "../scale";
import { isLastPageFull, lockerOf, type LogKind, type Server, slotOf } from "../server";
import { type Change, changeRow } from "./change";
import { commit, endStatement } from "./finish";
import { rollBack, rollBackStatement } from "./rollback";
import { type Frame, Trace } from "./trace";

export type Operation = { by: SessionId } & (
  | Change
  | { kind: "end-statement" }
  | { kind: "rollback-statement" }
  | { kind: "commit" }
  | { kind: "rollback" }
);

/** What the operation is called where "ときの処理" follows. */
export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "insert":
      return `行 ${operation.row} を挿入する`;
    case "update":
      return `行 ${operation.row} を更新する`;
    case "delete":
      return `行 ${operation.row} を削除する`;
    case "end-statement":
      return "ステートメントを終える";
    case "rollback-statement":
      return "今のステートメントだけを戻す";
    case "commit":
      return "コミットする";
    case "rollback":
      return "トランザクション全体を戻す";
  }
}

const isChange = (operation: Operation): operation is { by: SessionId } & Change => "row" in operation;

/** Whether the undo log has room for one more undo log record within the pages it may have. */
function hasRoom(server: Server, by: SessionId, kind: LogKind): boolean {
  const transaction = server.sessions[by];
  const log = transaction === undefined ? undefined : slotOf(server, transaction, kind);
  return log === undefined || log.pages.length < LOG_PAGES || !isLastPageFull(log);
}

export function canRun(server: Server, operation: Operation): boolean {
  const { by } = operation;
  const transaction = server.sessions[by];
  if (!isChange(operation)) {
    if (transaction === undefined) return false;
    const isInStatement = transaction.next > transaction.savepoint;
    return operation.kind === "commit" || operation.kind === "rollback" || isInStatement;
  }
  const { row } = operation;
  const now = server.rows[row];
  if ((lockerOf(server, row) ?? by) !== by) return false;
  if (!hasRoom(server, by, operation.kind === "insert" && now === undefined ? "insert" : "update")) return false;
  if (operation.kind === "insert") return now === undefined || now.isDeleted;
  if (now === undefined || now.isDeleted) return false;
  return operation.kind === "delete" || operation.value !== now.value;
}

export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const trace = new Trace(server, operation.by);
  if (isChange(operation)) changeRow(trace, operation);
  if (operation.kind === "end-statement") {
    endStatement(trace);
    trace.end("ステートメントが終わった。この後の変更は、次のステートメントのものになる");
  }
  if (operation.kind === "rollback-statement") rollBackStatement(trace);
  if (operation.kind === "commit") commit(trace);
  if (operation.kind === "rollback") rollBack(trace);
  return trace.frames;
}

/** The server that a list of operations leaves. */
export const after = (server: Server, operations: readonly Operation[]): Server =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.server ?? now, server);
