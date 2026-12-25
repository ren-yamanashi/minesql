import { describe, expect, it } from "vite-plus/test";
import { graphOf } from "../graph";
import type { Area, Point } from "../layout";
import { model } from "../types";
import { layoutOf } from "./flow-diagram";

const crosses = (from: Point, to: Point, { x, y, width, height }: Area): boolean =>
  Math.max(from.x, to.x) > x + 1 &&
  Math.min(from.x, to.x) < x + width - 1 &&
  Math.max(from.y, to.y) > y + 1 &&
  Math.min(from.y, to.y) < y + height - 1;

const overlaps = (a: Area, b: Area): boolean => crosses(a, { x: a.x + a.width, y: a.y + a.height }, b);

const looks = [true, false].flatMap((grouped) =>
  (["hexagon", "diamond"] as const).flatMap((shape) =>
    Object.keys(model.flows).map((flowId) => ({ flowId, grouped, shape })),
  ),
);

describe("layoutOf", () => {
  it.each(looks)("keeps the boxes, labels and arrows of $flowId apart ($shape, grouped: $grouped)", async (look) => {
    // GIVEN
    const graph = graphOf(model, look.flowId, look.grouped);

    // WHEN
    const placed = await layoutOf(graph, look.shape);

    // THEN
    const boxes = Object.entries(placed.nodes);
    const labels = Object.values(placed.arrows).flatMap((arrow) => arrow.label ?? []);
    const collisions = [
      ...boxes.flatMap(([a, area]) =>
        boxes.filter(([b, other]) => a !== b && overlaps(area, other)).map(([b]) => [a, b]),
      ),
      ...labels.flatMap((label) => boxes.filter(([, area]) => overlaps(label, area)).map(([id]) => ["label", id])),
      ...labels.flatMap((label) =>
        labels.filter((other) => other !== label && overlaps(label, other)).map(() => ["label"]),
      ),
      ...Object.entries(placed.arrows).flatMap(([arrow, { points }]) =>
        points
          .slice(1)
          .flatMap((to, i) => boxes.filter(([, area]) => crosses(points[i], to, area)).map(([id]) => [arrow, id])),
      ),
    ];
    expect(boxes).toHaveLength(graph.boxes.length);
    expect(collisions).toEqual([]);
    expect(Object.values(placed.arrows).every(({ points }) => points.length >= 2)).toBe(true);
  });
});
