import * as fc from "fast-check";
import { type Name, NAMES, OWN_ROWS, SHARED } from "../scale";
import { isEnding, type Server, startServer } from "../server";
import { canRun, type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ByRules } from "./by-rules";

const by = fc.constantFrom(...NAMES);
const mode = fc.constantFrom(undefined, undefined, "S" as const, "X" as const);
const isShared = fc.constantFrom(true, true, false);
const ofKind = <T extends string>(kind: T) => fc.record({ by, kind: fc.constant(kind) });

/** The row of an insertion depends on the ones before it, so a move is drawn without it. */
type Change = { by: Name; kind: "change"; isShared: boolean; how: "update" | "insert" };
type Read = { by: Name; kind: "read"; isShared: boolean; mode: "S" | "X" | undefined };
/** The next step of an end that has begun, whichever of the two it is. */
type NextStep = { by: Name; kind: "next-step" };
type Move = NextStep | Exclude<Operation, { kind: "statement" }> | Change | Read;

function operationOf(server: Server, move: Move): Operation | undefined {
  if (move.kind === "next-step") {
    const transaction = server.transactions[move.by];
    return isEnding(transaction) ? { by: move.by, kind: transaction.ending!.kind } : undefined;
  }
  if (move.kind !== "change" && move.kind !== "read") return move;
  const row = move.isShared ? SHARED : OWN_ROWS[move.by];
  if (move.kind === "read")
    return { by: move.by, kind: "statement", statement: { kind: "read", row, mode: move.mode } };
  const statement = { kind: move.how, row: move.how === "insert" ? server.nextRow : row };
  return { by: move.by, kind: "statement", statement };
}

/** An end begins seldom, so that a transaction reads again by its Read View after it or another one has changed the row. */
export const moves: fc.Arbitrary<Move[]> = fc.array(
  fc.oneof(
    { weight: 10, arbitrary: ofKind("begin") },
    { weight: 2, arbitrary: ofKind("begin-with-snapshot") },
    { weight: 12, arbitrary: fc.record({ by, kind: fc.constant("read" as const), isShared, mode }) },
    {
      weight: 8,
      arbitrary: fc.record({
        by,
        kind: fc.constant("change" as const),
        isShared,
        how: fc.constantFrom("update" as const, "insert" as const),
      }),
    },
    { weight: 3, arbitrary: ofKind("continue") },
    { weight: 16, arbitrary: ofKind("end-statement") },
    { weight: 2, arbitrary: ofKind("undo-statement") },
    { weight: 2, arbitrary: ofKind("timeout") },
    { weight: 1, arbitrary: ofKind("disconnect") },
    { weight: 2, arbitrary: ofKind("commit") },
    { weight: 14, arbitrary: ofKind("next-step") },
    { weight: 1, arbitrary: ofKind("rollback") },
    { weight: 2, arbitrary: fc.constant({ kind: "restart" as const }) },
  ),
  { maxLength: 200, size: "max" },
);

/** `counter-at-startup` has the counter go on 2 × 256 past the page, and `write-back-at-startup` has the page hold that value. */
function restart(expected: ByRules): void {
  expected.counter = expected.page + 2 * 256;
  expected.page = expected.counter;
  expected.limit = expected.counter;
  expected.begun.clear();
}

export type Played = { operation: Operation; frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Runs the operations that can run, and hands each to the check. The expected state goes on with the next one. */
export function play(list: readonly Move[], check: (played: Played) => void): Server {
  const expected = new ByRules();
  let before = startServer();
  for (const move of list) {
    const operation = operationOf(before, move);
    if (operation === undefined || !canRun(before, operation)) continue;
    const frames = run(before, operation);
    const now = frames.at(-1)?.server ?? before;
    if (operation.kind === "restart") restart(expected);
    else expected.apply(operation);
    check({ operation, frames, before, now, expected });
    before = now;
  }
  return before;
}

/** Checks each operation of random lists of operations. */
export const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(moves, (list) => {
      play(list, check);
    }),
    { numRuns: 1000 },
  );
