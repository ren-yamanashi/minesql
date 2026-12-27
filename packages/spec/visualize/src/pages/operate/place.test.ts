import { describe, expect, it } from "vite-plus/test";
import { examples } from "./examples";
import { frameOf, placeTree } from "./place";
import { run } from "./simulate/run";

describe("placeTree", () => {
  it("stands no two nodes of a level on each other, and all of them inside the picture", () => {
    for (const { tree, operation } of examples) {
      // GIVEN
      const trees = [tree, ...run(tree, operation).map((frame) => frame.tree)];
      const frame = frameOf(trees);
      for (const one of trees) {
        // WHEN
        const { nodes } = placeTree(one, frame);

        // THEN
        const places = [...nodes.values()];
        for (const { x, y } of places) {
          expect(x).toBeGreaterThanOrEqual(0);
          expect(y).toBeGreaterThanOrEqual(0);
          expect(x + frame.nodeWidth).toBeLessThanOrEqual(frame.width);
          const near = places.filter((other) => other.y === y && Math.abs(other.x - x) < frame.nodeWidth);
          expect(near).toHaveLength(1);
        }
      }
    }
  });
});
