import * as fc from "fast-check";
import type { Conditions, Table } from "../server";
import { run } from "../simulate/run";
import type { Frame } from "../simulate/trace";

/** An index condition is not handed to a scan from the upper end. */
export const conditionsOf: fc.Arbitrary<Conditions> = fc
  .record({
    isPoint: fc.boolean(),
    isBackward: fc.boolean(),
    hasCondition: fc.boolean(),
    wantsBuffer: fc.boolean(),
    isLocking: fc.boolean(),
    hasUnused: fc.boolean(),
  })
  .map((one) => ({ ...one, hasCondition: one.hasCondition && !one.isBackward }));

/** The records have many keys in the range and on its ends, and some indexes end inside of it. */
export const tables: fc.Arbitrary<Table> = fc.record({
  records: fc
    .array(
      fc.record({
        a: fc.oneof(
          { weight: 2, arbitrary: fc.constant(5) },
          { weight: 5, arbitrary: fc.integer({ min: 1, max: 16 }) },
        ),
        b: fc.integer({ min: 1, max: 6 }),
      }),
      { maxLength: 45, size: "max" },
    )
    .map((records) => records.toSorted((one, other) => one.a - other.a || one.b - other.b)),
  bufferRows: fc.integer({ min: 2, max: 12 }),
});

export type Scene = { conditions: Conditions; table: Table };
export type Played = Scene & {
  frames: Frame[];
  /** The frames of the calls for a row. */
  calls: Frame[];
};

export function play({ conditions, table }: Scene): Played {
  const frames = run(conditions, table);
  return { conditions, table, frames, calls: frames.filter(({ read }) => read !== undefined) };
}

export const scenes: fc.Arbitrary<Scene> = fc.record({ conditions: conditionsOf, table: tables });

/** Checks the steps of random statements on random indexes. */
export const everyStatement = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(scenes, (scene) => {
      check(play(scene));
    }),
    { numRuns: 1000 },
  );
