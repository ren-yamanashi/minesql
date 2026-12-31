import type { RowId, SessionId } from "../scale";
import { type Level, lockerOf, type Server } from "../server";
import { type Change, changeRow } from "./change";
import { begin, commit } from "./finish";
import { purge } from "./purge";
import { readRow } from "./read";
import { rollBack } from "./rollback";
import { type Frame, Trace } from "./trace";

export type Operation =
  | { kind: "purge" }
  | ({ by: SessionId } & (
      | Change
      | { kind: "begin"; level: Level }
      | { kind: "read"; row: RowId }
      | { kind: "commit" }
      | { kind: "rollback" }
    ));

/** What the operation is called where "ときの処理" follows. */
export function operationText(operation: Operation): string {
  if (operation.kind === "purge") return "パージを 1 回進める";
  if (operation.kind === "begin") return `${operation.by} を始める`;
  const what = {
    commit: () => "コミットする",
    rollback: () => "ロールバックする",
    read: (row: RowId) => `行 ${row} を読む`,
    insert: (row: RowId) => `行 ${row} を挿入する`,
    update: (row: RowId) => `行 ${row} を更新する`,
    delete: (row: RowId) => `行 ${row} を削除する`,
  }[operation.kind];
  return `${operation.by} が${what("row" in operation ? operation.row : 10)}`;
}

export function canRun(server: Server, operation: Operation): boolean {
  if (operation.kind === "purge") return true;
  const { by, kind } = operation;
  if ((server.sessions[by] === undefined) !== (kind === "begin")) return false;
  if (kind !== "insert" && kind !== "update" && kind !== "delete") return true;
  const { row } = operation;
  if ((lockerOf(server, row) ?? by) !== by) return false;
  const now = server.rows[row];
  const isThere = now !== undefined && !now.isDeleted;
  if (kind === "insert") return !isThere;
  return isThere && (kind === "delete" || operation.value !== now.value);
}

export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const isWork = operation.kind !== "purge" && operation.kind !== "begin" && operation.kind !== "read";
  const trace = new Trace(isWork ? { ...server, isActive: true } : server);
  switch (operation.kind) {
    case "purge":
      purge(trace);
      break;
    case "begin":
      begin(trace, operation.by, operation.level);
      break;
    case "read":
      readRow(trace, operation.by, operation.row);
      break;
    case "commit":
      commit(trace, operation.by);
      break;
    case "rollback":
      rollBack(trace, operation.by);
      break;
    default:
      changeRow(trace, operation.by, operation);
  }
  return trace.frames;
}

/** The server that a list of operations leaves. */
export const after = (server: Server, operations: readonly Operation[]): Server =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.server ?? now, server);
