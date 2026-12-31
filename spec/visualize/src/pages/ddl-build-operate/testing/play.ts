import * as fc from "fast-check";
import { MAX_FILL, MEMORIES, MIN_FILL, SIZES } from "../scale";
import { type Kind, KINDS, type Server, type Settings, startServer } from "../server";
import { type Operation, run } from "../simulate/run";
import type { Frame } from "../simulate/trace";
import { ByRules } from "./by-rules";

export type Build = { kind: Kind; settings: Settings; operations: readonly Operation[] };

const settings: fc.Arbitrary<Settings> = fc.record({
  fill: fc.oneof(fc.constant(MAX_FILL), fc.integer({ min: MIN_FILL, max: MAX_FILL })),
  threads: fc.constantFrom(1 as const, 2 as const),
  size: fc.constantFrom(...SIZES),
  memory: fc.constantFrom(...MEMORIES),
});

const operation: fc.Arbitrary<Operation> = fc.oneof(
  { weight: 5, arbitrary: fc.constant({ kind: "step" as const }) },
  { weight: 1, arbitrary: fc.constant({ kind: "stage" as const }) },
);

/** A build has 20 steps at most. */
export const builds: fc.Arbitrary<Build> = fc.record({
  kind: fc.constantFrom(...KINDS),
  settings,
  operations: fc.array(operation, { maxLength: 24, size: "max" }),
});

export type Played = { frames: Frame[]; before: Server; now: Server; expected: ByRules };

/** Hands each operation of the build to the check, until the build is over. */
export function play({ kind, settings: chosen, operations }: Build, check: (played: Played) => void): void {
  const expected = new ByRules(kind, chosen);
  let before = startServer(kind, chosen);
  for (const one of operations) {
    const frames = run(before, one);
    const now = frames.at(-1)?.server;
    if (now === undefined) return;
    expected.apply(one);
    check({ frames, before, now, expected });
    before = now;
  }
}

/** Checks each operation of random builds. */
export const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(builds, (build) => {
      play(build, check);
    }),
    { numRuns: 1000 },
  );
