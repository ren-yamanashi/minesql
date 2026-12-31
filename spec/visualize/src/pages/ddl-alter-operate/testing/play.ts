import * as fc from "fast-check";
import { examples } from "../examples";
import { PARENTS, TEXTS } from "../scale";
import { currentColumns, idOf, type Server, startServer, type Value } from "../server";
import { canRun, type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ALGORITHMS, changesFor } from "../statement";
import { ByRules } from "./by-rules";

const pick = fc.nat({ max: 1000 });
const choice = fc.record({
  kind: fc.constantFrom("alter", "alter", "alter", "pair", "pair", "insert", "update", "update", "read"),
  picks: fc.tuple(pick, pick, pick),
  algorithm: fc.constantFrom(undefined, undefined, undefined, undefined, ...ALGORITHMS),
});
type Choice = typeof choice extends fc.Arbitrary<infer T> ? T : never;

// The servers that the operations alone reach seldom or never: other starts, and those of the examples
const SERVERS: readonly Server[] = [startServer(), ...examples.map(({ server }) => server)].filter(
  ({ table }) => table.rowVersion === 0 && table.foreignKeys.length === 0,
);

/** A server to start with, and choices that become operations on what the ones before leave. */
export const moves = fc.record({
  server: fc.constantFrom(...SERVERS),
  choices: fc.array(choice, { maxLength: 25, size: "max" }),
});
type Moves = typeof moves extends fc.Arbitrary<infer T> ? T : never;

const at = <T>(list: readonly T[], place: number): T => list[place % list.length];

function operationOf({ table }: Server, { kind, picks: [one, two, three], algorithm }: Choice): Operation {
  const columns = currentColumns(table);
  const valueOf = (type: string, place: number): Value => (type === "INT" ? at(PARENTS, place) : at(TEXTS, place));
  switch (kind) {
    case "insert":
      return {
        kind,
        values: columns.map(({ name, type }) =>
          name === table.primaryKey.at(-1) ? one % 60 : valueOf(type.kind, two),
        ),
      };
    case "update": {
      const { name, type } = at(columns, two);
      const id = table.rows.length === 0 ? 0 : idOf(table, at(table.rows, one));
      return { kind, id, column: name, value: valueOf(type.kind, three) };
    }
    case "read":
      return { kind };
    default: {
      const first = at(changesFor(table), one);
      const second = kind === "pair" ? [at(changesFor(table, [first]), two)] : [];
      return { kind: "alter", changes: [first, ...second], algorithm };
    }
  }
}

export type Played = { operation: Operation; frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Runs the operations that can run, and hands each to the check. The expected state goes on with the next one. */
export function play({ server, choices }: Moves, check: (played: Played) => void): void {
  const expected = new ByRules(server);
  let before = server;
  for (const one of choices) {
    const operation = operationOf(before, one);
    if (!canRun(before, operation)) continue;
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
