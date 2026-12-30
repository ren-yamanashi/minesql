import * as fc from "fast-check";
import { NAMES, OWN_ROWS, SHARED } from "../scale";
import { type Server, startServer } from "../server";
import { canRun, type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ByRules } from "./by-rules";

const by = fc.constantFrom(...NAMES);
const mode = fc.constantFrom(undefined, "S" as const, "X" as const);
const isShared = fc.boolean();
const ofKind = <T extends string>(kind: T) => fc.record({ by, kind: fc.constant(kind) });

/** The row of an insertion depends on the ones before it, so a move is drawn without it. */
type Change = { by: Operation["by"]; kind: "change"; isShared: boolean; how: "update" | "insert" };
type Read = { by: Operation["by"]; kind: "read"; isShared: boolean; mode: "S" | "X" | undefined };
type Move = Exclude<Operation, { kind: "statement" }> | Change | Read;

function operationOf(server: Server, move: Move): Operation {
  if (move.kind !== "change" && move.kind !== "read") return move;
  const row = move.isShared ? SHARED : OWN_ROWS[move.by];
  if (move.kind === "read")
    return { by: move.by, kind: "statement", statement: { kind: "read", row, mode: move.mode } };
  const statement = { kind: move.how, row: move.how === "insert" ? server.nextRow : row };
  return { by: move.by, kind: "statement", statement };
}

export const moves: fc.Arbitrary<Move[]> = fc.array(
  fc.oneof(
    { weight: 2, arbitrary: ofKind("begin") },
    { weight: 4, arbitrary: fc.record({ by, kind: fc.constant("read" as const), isShared, mode }) },
    {
      weight: 4,
      arbitrary: fc.record({
        by,
        kind: fc.constant("change" as const),
        isShared,
        how: fc.constantFrom("update" as const, "insert" as const),
      }),
    },
    { weight: 3, arbitrary: ofKind("continue") },
    { weight: 5, arbitrary: ofKind("end-statement") },
    { weight: 2, arbitrary: ofKind("undo-statement") },
    { weight: 9, arbitrary: ofKind("commit") },
    { weight: 3, arbitrary: ofKind("rollback") },
  ),
  { maxLength: 200, size: "max" },
);

export type Played = { operation: Operation; frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Runs the operations that can run, and hands each to the check. The expected state goes on with the next one. */
export function play(list: readonly Move[], check: (played: Played) => void): Server {
  const expected = new ByRules();
  let before = startServer();
  for (const move of list) {
    const operation = operationOf(before, move);
    if (!canRun(before, operation)) continue;
    const frames = run(before, operation);
    const now = frames.at(-1)?.server ?? before;
    expected.apply(operation);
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
