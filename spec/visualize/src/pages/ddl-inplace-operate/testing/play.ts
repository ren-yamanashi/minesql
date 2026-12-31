import * as fc from "fast-check";
import { FIRST_ROWS, KEY_STEP, MAX_KEY, MAX_VALUE, NAMES } from "../scale";
import { type Server, startServer, type Statement, STATEMENTS } from "../server";
import { canRun, type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ByRules } from "./by-rules";

const by = fc.constantFrom(...NAMES);
const key = fc.integer({ min: 1, max: MAX_KEY / KEY_STEP }).map((steps) => steps * KEY_STEP);
// A few values, so that rows with the same value and changes back to an old value are drawn too
const value = fc.integer({ min: 1, max: 6 }).map((tens) => tens * 10 + 5);

const operation: fc.Arbitrary<Operation> = fc.oneof(
  { weight: 5, arbitrary: fc.constant({ kind: "advance" as const }) },
  { weight: 3, arbitrary: fc.record({ by, kind: fc.constant("insert" as const), key, value }) },
  { weight: 3, arbitrary: fc.record({ by, kind: fc.constant("update" as const), key, value }) },
  { weight: 2, arbitrary: fc.record({ by, kind: fc.constant("update id" as const), key, newKey: key }) },
  { weight: 2, arbitrary: fc.record({ by, kind: fc.constant("delete" as const), key }) },
  { weight: 3, arbitrary: fc.record({ by, kind: fc.constantFrom("commit" as const, "roll back" as const) }) },
  {
    weight: 2,
    arbitrary: fc.record({ kind: fc.constantFrom("open view" as const, "read table" as const, "end reader" as const) }),
  },
);

/** The operations on a table that one statement changes. */
export type Moves = { statement: Statement; operations: Operation[] };

// A row that T1 changes during the DDL, whose old value T2 takes later: a rollback of T1 then brings the value back,
// which lists of operations that do not depend on each other hardly ever do
const advance: Operation = { kind: "advance" };
const takenBack: fc.Arbitrary<Operation[]> = fc
  .integer({ min: 3, max: 6 })
  .map((steps) => [
    advance,
    { by: "T1", kind: "update", key: FIRST_ROWS[1][0], value: MAX_VALUE },
    ...Array.from({ length: steps }, () => advance),
    { by: "T2", kind: "insert", key: MAX_KEY, value: FIRST_ROWS[1][1] },
  ]);

export const moves: fc.Arbitrary<Moves> = fc
  .record({
    statement: fc.constantFrom(...STATEMENTS),
    head: fc.oneof({ weight: 5, arbitrary: fc.constant([]) }, { weight: 1, arbitrary: takenBack }),
    // The run of one DDL has few steps, so that a longer list only adds changes after its end
    tail: fc.array(operation, { maxLength: 80, size: "max" }),
  })
  .map(({ statement, head, tail }) => ({ statement, operations: [...head, ...tail] }));

export type Played = { operation: Operation; frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Runs the operations that can run, and hands each to the check. The expected state goes on with the next one. */
export function play({ statement, operations }: Moves, check: (played: Played) => void): void {
  const expected = new ByRules(statement);
  let before = startServer(statement);
  for (const one of operations) {
    if (!canRun(before, one)) continue;
    const frames = run(before, one);
    const now = frames.at(-1)?.server ?? before;
    expected.apply(one);
    check({ operation: one, frames, before, now, expected });
    before = now;
  }
}

/** Checks each operation of random lists of operations. */
export const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(moves, (list) => {
      play(list, check);
    }),
    { numRuns: 2000 },
  );
