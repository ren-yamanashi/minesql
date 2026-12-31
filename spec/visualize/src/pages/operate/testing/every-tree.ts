import { describe, expect, it } from "vite-plus/test";
import { emptyTree, type Operation } from "../simulate/run";
import { marksOf, PROPERTIES, shapeOf, stepOf } from "./properties";

/** Test files run at the same time and the tests of one file do not, so as many files each check a part of the trees. */
const PARTS = 4;

/** A rollback leaves a tree that a delete and a purge leave too. */
const CHANGES: Operation["kind"][] = ["insert", "update", "delete", "purge"];

/** Declares the tests that reach every tree and check the properties on each fourth one, from the part-th on. */
export function testEveryTree(part: 1 | 2 | 3 | 4): void {
  describe(`every tree, part ${part} of ${PARTS}`, () => {
    it.each([
      { count: 6, sizes: [1], trees: 33520 },
      { count: 3, sizes: [1, 2], trees: 4409 },
    ])(
      "holds every property on every tree that $count keys of the sizes $sizes can reach with one delete mark at a time",
      ({ count, sizes, trees }) => {
        // GIVEN
        const keys = Array.from({ length: count }, (_, at) => at + 1);
        const operations: Operation[] = [
          { kind: "purge" },
          ...keys.flatMap((key): Operation[] => [
            ...sizes.map((size): Operation => ({ kind: "insert", key, size })),
            // With one size, an update changes nothing that steers an operation
            ...(sizes.length > 1 ? sizes.map((size): Operation => ({ kind: "update", key, size })) : []),
            { kind: "delete", key },
            { kind: "rollback", key },
            { kind: "search", key },
            { kind: "scan", key },
            { kind: "scan", key, isBackward: true },
            { kind: "scan", key, isBackward: true, interrupt: { kind: "purge" } },
            { kind: "scan", key, isBackward: true, interrupt: { kind: "purge" }, isLate: true },
            { kind: "estimate", key: 1, to: key },
            { kind: "estimate", key, to: count },
          ]),
        ];
        const changes = operations.filter(({ kind }) => CHANGES.includes(kind));
        const reached = new Map([[shapeOf(emptyTree, sizes.length === 1), emptyTree]]);

        // WHEN
        let at = 0;
        for (const tree of reached.values()) {
          const isChecked = at % PARTS === part - 1;
          at += 1;
          for (const operation of isChecked ? operations : changes) {
            const step = stepOf(tree, operation);
            // Trees with a delete mark that an insert took off are as many again, and such a mark steers only a purge
            // and a rollback, so the test checks the two and goes on from the tree that the purge leaves
            const isReused = marksOf(step.after).some(({ isTakenOff }) => isTakenOff);
            const purged = isReused ? stepOf(step.after, { kind: "purge" }) : undefined;
            const refused =
              isChecked && isReused && "key" in operation
                ? stepOf(step.after, { kind: "rollback", key: operation.key })
                : undefined;
            const steps = [step, purged, refused].filter((one) => one !== undefined);
            const after = purged?.after ?? step.after;

            // THEN
            if (isChecked) for (const one of steps) for (const holds of Object.values(PROPERTIES)) holds(one);
            const marked = marksOf(after);
            const shape = shapeOf(after, sizes.length === 1);
            // Trees with more marks are 10 times as many, and the series of operations cover them
            if (marked.length <= 1 && !reached.has(shape)) reached.set(shape, after);
          }
        }
        expect(reached.size).toBe(trees);
      },
      300_000,
    );
  });
}
