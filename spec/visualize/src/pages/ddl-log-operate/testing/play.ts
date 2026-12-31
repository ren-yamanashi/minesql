import * as fc from "fast-check";
import { NAMES, type Server, startServer, type Statement } from "../server";
import { canRun, type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ByRules } from "./by-rules";

const EVERY_STATEMENT: readonly Statement[] = NAMES.flatMap((name): Statement[] => [
  { kind: "create", name },
  { kind: "drop", name },
  ...NAMES.map((to): Statement => ({ kind: "rename", name, to })),
]);

/** Starts one of the statements that can start, which a drawn statement would seldom be. */
type Begin = { kind: "begin one"; pick: number };
type Move = Exclude<Operation, { kind: "begin" }> | Begin;

const chosen = (server: Server, { pick }: Begin): Operation | undefined => {
  const able = EVERY_STATEMENT.map((statement): Operation => ({ kind: "begin", statement })).filter((operation) =>
    canRun(server, operation),
  );
  return able[pick % able.length];
};

const failure = fc.record({ kind: fc.constant("fail next delete" as const), isOn: fc.boolean() });

const ofKind = <K extends string>(kind: K) => fc.constant({ kind });

export const moves: fc.Arbitrary<Move[]> = fc.array(
  fc.oneof(
    { weight: 6, arbitrary: fc.record({ kind: fc.constant("begin one" as const), pick: fc.nat(20) }) },
    { weight: 20, arbitrary: ofKind("advance" as const) },
    { weight: 4, arbitrary: ofKind("commit" as const) },
    { weight: 2, arbitrary: ofKind("roll back" as const) },
    { weight: 8, arbitrary: ofKind("replay" as const) },
    { weight: 2, arbitrary: ofKind("replay and crash" as const) },
    { weight: 2, arbitrary: ofKind("crash" as const) },
    { weight: 8, arbitrary: ofKind("start" as const) },
    { weight: 1, arbitrary: failure },
  ),
  { maxLength: 250, size: "max" },
);

export type Played = { operation: Operation; frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Runs the operations that can run, and hands each to the check. The expected state goes on with the next one. */
export function play(list: readonly Move[], check: (played: Played) => void): void {
  const expected = new ByRules();
  let before = startServer();
  for (const move of list) {
    const operation = move.kind === "begin one" ? chosen(before, move) : move;
    if (operation === undefined || !canRun(before, operation)) continue;
    const frames = run(before, operation);
    const now = frames.at(-1)?.server ?? before;
    expected.apply(operation);
    check({ operation, frames, before, now, expected });
    before = now;
  }
}

/** Checks each operation of random lists of operations. */
export const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(moves, (list) => {
      play(list, check);
    }),
    { numRuns: 1000 },
  );
