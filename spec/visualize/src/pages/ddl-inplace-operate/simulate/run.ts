import type { Name } from "../scale";
import type { Server } from "../server";
import { ADVANCE, canAdvance, NEXT_TEXTS } from "./ddl";
import { canChange, changeRow, type Dml, dmlText, endTransaction } from "./dml";
import { type Frame, Trace } from "./trace";

export type Operation = Dml | { by: Name; kind: "commit" | "roll back" } | { kind: "advance" };

/** The title of the operation, which for the DDL depends on how far it has come. */
export function operationText({ next }: Server, operation: Operation): string {
  switch (operation.kind) {
    case "advance":
      return `DDL: ${NEXT_TEXTS[next]}`;
    case "commit":
      return `${operation.by} をコミットする`;
    case "roll back":
      return `${operation.by} をロールバックする`;
    default:
      return dmlText(operation);
  }
}

export function canRun(server: Server, operation: Operation): boolean {
  switch (operation.kind) {
    case "advance":
      return canAdvance(server);
    case "commit":
    case "roll back":
      return server.transactions[operation.by] !== undefined;
    default:
      return canChange(server, operation);
  }
}

function carryOut(trace: Trace, operation: Operation): string {
  switch (operation.kind) {
    case "advance": {
      const { next } = trace.server;
      return next === "committed" || next === "rolled back" ? "" : ADVANCE[next](trace);
    }
    case "commit":
    case "roll back":
      return endTransaction(trace, operation.by, operation.kind === "commit");
    default:
      return changeRow(trace, operation);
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
