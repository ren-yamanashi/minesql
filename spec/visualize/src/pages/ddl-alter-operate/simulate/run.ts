import type { Server } from "../server";
import { type Algorithm, canAlter, type Change, type Method, statementText } from "../statement";
import { copy } from "./copy";
import { canChange, changeRow, type Dml, dmlText } from "./dml";
import { alterInPlace } from "./in-place";
import { alterInstantly } from "./instant";
import { judge } from "./judge";
import { rebuild } from "./rebuild";
import { type Frame, Trace } from "./trace";

export type Operation = Dml | { kind: "alter"; changes: readonly Change[]; algorithm?: Algorithm };

/** What the reader has the server do. The titles of the player go on from its verb. */
export const operationText = ({ table }: Server, operation: Operation): string =>
  `${operation.kind === "alter" ? statementText(operation) : dmlText(table, operation)} を実行する`;

export const canRun = (server: Server, operation: Operation): boolean =>
  operation.kind === "alter" ? canAlter(server.table, operation.changes) : canChange(server, operation);

const CARRY_OUT: Record<Method, (trace: Trace) => string> = {
  instant: alterInstantly,
  "in-place": alterInPlace,
  rebuild,
  copy,
};

function carryOut(trace: Trace, operation: Operation): string {
  if (operation.kind !== "alter") return changeRow(trace, operation);
  const { changes, algorithm } = operation;
  trace.set({ statement: { changes, algorithm, verdicts: [] } });
  const method = judge(trace);
  if (method === undefined) return `エラー: ${trace.statement.error}。テーブルは変わらない`;
  return CARRY_OUT[method](trace);
}

/** The steps of one operation, or none when the server is not in a state for it. */
export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  const trace = new Trace({ ...server, statement: undefined, read: undefined });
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
