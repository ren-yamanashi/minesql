import { describe, expect, it } from "vite-plus/test";
import { emptyTree, type Operation } from "../simulate/run";
import { marksOf, PROPERTIES, shapeOf, stepOf } from "./properties";

/** Test files run at the same time and the tests of one file do not, so as many files each check a part of the trees. */
const PARTS = 4;

const CHANGES: Operation["kind"][] = ["insert", "update", "delete", "purge", "rollback"];

/** Declares the tests that reach every tree and check the properties on each fourth one, from the part-th on. */
export function testEveryTree(part: 1 | 2 | 3 | 4): void {
  describe(`every tree, part ${part} of ${PARTS}`, () => {
    it.each([
      { count: 6, sizes: [1], trees: 61033 },
      { count: 3, sizes: [1, 2], trees: 5322 },
    ])(
      "holds every property on every tree that $count keys of the sizes $sizes can reach with one delete mark that a purge still comes for at a time",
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
        const reached = new Map([[shapeOf(emptyTree), emptyTree]]);

        // WHEN
        let at = 0;
        for (const tree of reached.values()) {
          const isChecked = at % PARTS === part - 1;
          at += 1;
          for (const operation of isChecked ? operations : changes) {
            const step = stepOf(tree, operation);

            // THEN
            if (isChecked) for (const holds of Object.values(PROPERTIES)) holds(step);
            const marked = marksOf(step.after);
            const shape = shapeOf(step.after);
            // Trees with more marks are 10 times as many, and the series of operations cover them
            if (marked.length <= 1 && !reached.has(shape)) reached.set(shape, step.after);
          }
        }
        expect(reached.size).toBe(trees);
      },
      300_000,
    );
  });
}
