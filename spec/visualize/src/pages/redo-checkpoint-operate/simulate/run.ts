import { isWaiting, type Space } from "../space";
import { change } from "./change";
import { checkpointerRound } from "./checkpointer";
import { cleanerRound } from "./cleaner";
import { type Frame, Trace } from "./trace";

export type Operation = "change" | "cleaner" | "checkpointer";

/** What the operation is called where "〜ときの処理" follows. */
export const operationText: Record<Operation, string> = {
  change: "変更を続ける",
  cleaner: "ページクリーナーが 1 周する",
  checkpointer: "チェックポイントのスレッドが 1 周する",
};

/** Whether the operation can start, which a change cannot while its thread waits for the free space. */
export const canRun = (space: Space, operation: Operation): boolean => operation !== "change" || !isWaiting(space);

const OPERATIONS = { change, cleaner: cleanerRound, checkpointer: checkpointerRound };

const traceOf = (space: Space, operation: Operation): Trace => {
  const trace = new Trace(space);
  if (canRun(space, operation)) OPERATIONS[operation](trace);
  return trace;
};

export const run = (space: Space, operation: Operation): Frame[] => traceOf(space, operation).frames;

/** The state that a list of operations leaves. */
export const after = (space: Space, operations: readonly Operation[]): Space =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.space ?? now, space);
