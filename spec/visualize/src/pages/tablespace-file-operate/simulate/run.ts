import { fileAt, pathOf, type Server, SYSTEM, type TableName, UNDO } from "../disk";
import { MIB, MOST_MIB, SYSTEM_GROWTH, UNDO_WIDTH_MOST } from "../scale";
import { createTable } from "./create";
import { dropTable, placeCopy, removeCopy } from "./drop";
import { extendSystem, extendUndo, type Gap, gapText } from "./extend";
import { startServer, stopServer } from "./start";
import { type Frame, Trace } from "./trace";

export type Operation =
  | { kind: "create"; table: TableName; indexes: number }
  | { kind: "drop"; table: TableName }
  | { kind: "place"; from: TableName; to: TableName }
  | { kind: "remove"; path: string }
  | { kind: "stop" }
  | { kind: "start" }
  | { kind: "extend-system" }
  | { kind: "extend-undo"; gap: Gap };

export function operationText(operation: Operation, server: Server): string {
  switch (operation.kind) {
    case "create":
      return `インデックスが ${operation.indexes} つのテーブル ${operation.table} を作る`;
    case "drop":
      return `テーブル ${operation.table} を消す`;
    case "place":
      return `${pathOf(operation.from)} のコピーを ${pathOf(operation.to)} に置く`;
    case "remove":
      return `置いたファイル ${operation.path} を消す`;
    case "stop":
      return "サーバーを止める";
    case "start":
      return "サーバーを起動する";
    case "extend-system":
      return "システムテーブルスペースを伸ばす";
    case "extend-undo":
      return server.memory?.hasExtendedUndo === true
        ? `undo テーブルスペースを、前の伸長から ${gapText[operation.gap]}後に伸ばす`
        : "undo テーブルスペースを、起動してから初めて伸ばす";
  }
}

const hasTable = ({ disk }: Server, table: TableName): boolean => disk.tables.some(({ name }) => name === table);
const hasRoom = ({ disk }: Server, path: string, growth: number): boolean =>
  (fileAt(disk, path)?.pages ?? 0) + growth * MIB <= MOST_MIB * MIB;

/** Whether the server in this state can take the operation. A stopped server takes no request. */
export function canRun(server: Server, operation: Operation): boolean {
  const isRunning = server.memory !== undefined;
  switch (operation.kind) {
    case "create":
      return isRunning && !hasTable(server, operation.table);
    case "drop":
      return isRunning && hasTable(server, operation.table);
    case "place":
      return hasTable(server, operation.from) && fileAt(server.disk, pathOf(operation.to)) === undefined;
    case "remove":
      return fileAt(server.disk, operation.path)?.isPlaced === true;
    case "stop":
      return isRunning;
    case "start":
      return !isRunning;
    case "extend-system":
      return isRunning && hasRoom(server, SYSTEM, SYSTEM_GROWTH);
    case "extend-undo":
      return (
        isRunning &&
        hasRoom(server, UNDO, UNDO_WIDTH_MOST) &&
        (operation.gap === "slow" || server.memory?.hasExtendedUndo === true)
      );
  }
}

/** The frames of the operation on the server. An operation that the server cannot take has none. */
export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const trace = new Trace(server);
  switch (operation.kind) {
    case "create":
      createTable(trace, operation.table, operation.indexes);
      break;
    case "drop":
      dropTable(trace, operation.table);
      break;
    case "place":
      placeCopy(trace, operation.from, operation.to);
      break;
    case "remove":
      removeCopy(trace, operation.path);
      break;
    case "stop":
      stopServer(trace);
      break;
    case "start":
      startServer(trace);
      break;
    case "extend-system":
      extendSystem(trace);
      break;
    case "extend-undo":
      extendUndo(trace, operation.gap);
      break;
  }
  return trace.frames;
}

/** The server that the operations leave, one after another. */
export const after = (server: Server, operations: readonly Operation[]): Server =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.server ?? now, server);
