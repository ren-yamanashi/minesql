import * as fc from "fast-check";
import { NAMES } from "../scale";
import { LEVELS, type Server, startServer } from "../server";
import { canRun, type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ByRules } from "./by-rules";

const by = fc.constantFrom(...NAMES);
// The keys of the first records come up often, so that the transactions meet
const key = fc.oneof(
  { weight: 3, arbitrary: fc.constantFrom(10, 20, 30, 40) },
  { weight: 2, arbitrary: fc.constantFrom(5, 15, 25, 45) },
);
const mode = fc.constantFrom("S" as const, "X" as const);
const range = fc.record({ mode, one: key, other: key }).map(({ mode: asked, one, other }) => ({
  kind: "read" as const,
  mode: asked,
  from: Math.min(one, other),
  to: Math.max(one, other),
}));
const statement = fc.oneof(
  { weight: 4, arbitrary: range },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("update" as const), key }) },
  { weight: 3, arbitrary: fc.record({ kind: fc.constant("delete" as const), key }) },
  { weight: 4, arbitrary: fc.record({ kind: fc.constant("insert" as const), key }) },
);
const ofKind = <T extends string>(kind: T) => fc.record({ by, kind: fc.constant(kind) });

/** Stands for one of the operations that only a few states allow, which a drawn operation would seldom meet. */
type Waited = { kind: "waited"; pick: number };
type Move = Operation | Waited;

const chosen = (server: Server, { pick }: Waited): Operation | undefined => {
  const all: Operation[] = [
    ...NAMES.map((name): Operation => ({ by: name, kind: "continue" })),
    ...server.records.map((record): Operation => ({ kind: "purge", key: record.key })),
  ];
  const able = all.filter((operation) => canRun(server, operation));
  return able[pick % able.length];
};

export const moves: fc.Arbitrary<Move[]> = fc.array(
  fc.oneof(
    {
      weight: 6,
      arbitrary: fc.record({ by, kind: fc.constant("begin" as const), level: fc.constantFrom(...LEVELS) }),
    },
    { weight: 14, arbitrary: fc.record({ by, kind: fc.constant("statement" as const), statement }) },
    { weight: 8, arbitrary: fc.record({ kind: fc.constant("waited" as const), pick: fc.nat(7) }) },
    { weight: 2, arbitrary: ofKind("commit") },
    { weight: 1, arbitrary: ofKind("rollback") },
    { weight: 2, arbitrary: fc.constant<Operation>({ kind: "round" }) },
    { weight: 1, arbitrary: fc.constant<Operation>({ kind: "advance" }) },
  ),
  { maxLength: 250, size: "max" },
);

export type Played = { operation: Operation; frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Runs the operations that can run, and hands each to the check. The expected state goes on with the next one. */
export function play(list: readonly Move[], check: (played: Played) => void): Server {
  const expected = new ByRules();
  let before = startServer();
  for (const move of list) {
    const operation = move.kind === "waited" ? chosen(before, move) : move;
    if (operation === undefined || !canRun(before, operation)) continue;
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
