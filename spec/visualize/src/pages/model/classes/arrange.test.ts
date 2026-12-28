import { describe, expect, it } from "vite-plus/test";
import { models } from "../../../model/model";
import { type Arrangement, arranged, bounded, type Grab, moved, savedOf } from "./arrange";
import kept from "./arrangement.json";
import { type ClassModel, classModel, isFrameLike } from "./graph";
import { leastSize, type Placed, type PlacedBox, type Point } from "./layout";
import { isOnEdge } from "./route";
import { draw, type Drawing, drawingIn, keyOf } from "./sheets";

const drawing = await draw(classModel, {});
const btree = drawingIn(drawing, "btree").placed;
const drawings = Object.fromEntries(
  await Promise.all(
    Object.entries(models).map(async ([module, model]) => [module, await draw(model as unknown as ClassModel, {})]),
  ),
) as Record<string, Drawing>;

const boxIn = (placed: Placed, id: string | undefined): PlacedBox => {
  const found = placed.boxes.find(({ box }) => box.id === id);
  if (found === undefined) throw new Error(`no box: ${id}`);
  return found;
};
const looseIn = (placed: Placed): string[] =>
  placed.lines
    .filter(({ line, points }) => {
      const isSquare = points
        .slice(1)
        .every(({ x, y }, at) => Math.abs(x - points[at].x) < 0.5 || Math.abs(y - points[at].y) < 0.5);
      const isJoined =
        isOnEdge(boxIn(placed, line.from), points[0]) && isOnEdge(boxIn(placed, line.to), points.at(-1)!);
      return !isSquare || !isJoined;
    })
    .map(({ line }) => line.id);
const spilledIn = (placed: Placed): string[] =>
  placed.boxes
    .filter((one) => {
      if (one.box.frame === undefined) return false;
      const frame = boxIn(placed, one.box.frame);
      const isIn = one.x >= frame.x && one.y >= frame.y;
      return !isIn || one.x + one.width > frame.x + frame.width || one.y + one.height > frame.y + frame.height;
    })
    .map(({ box }) => box.id);

describe("moved", () => {
  const far: Point[] = [
    { x: 400, y: 0 },
    { x: -400, y: 60 },
    { x: 30, y: 500 },
    { x: -10, y: -500 },
  ];

  it("keeps every line on its boxes and every box in its frame, wherever a box is taken", () => {
    // GIVEN
    const grabs = btree.boxes.flatMap(({ box }) =>
      far.map((by) => ({ grab: { kind: "box", id: box.id } as Grab, by })),
    );

    // WHEN
    const wrong = grabs.filter(({ grab, by }) => {
      const result = moved(btree, grab, by);
      return looseIn(result).length > 0 || spilledIn(result).length > 0;
    });

    // THEN
    expect(wrong).toEqual([]);
  });

  it("takes what is in a frame along", () => {
    // GIVEN
    const group = btree.boxes.find(({ box }) => box.look === "group");
    const inner = btree.boxes.filter(({ box }) => box.frame === group?.box.id);

    // WHEN
    const result = moved(btree, { kind: "box", id: group?.box.id ?? "" }, { x: 0, y: 200 });

    // THEN
    expect(inner.length).toBeGreaterThan(0);
    expect(inner.filter(({ box, y }) => Math.abs(boxIn(result, box.id).y - y - 200) > 4)).toEqual([]);
  });

  it("does not make a box smaller than its text", () => {
    // GIVEN: the box of the nodes, which opens
    const by = { x: -5000, y: -5000 };

    // WHEN
    const result = moved(btree, { kind: "corner", id: "btree.node", isFirst: false }, by);

    // THEN
    const { width, height } = boxIn(result, "btree.node");
    expect({ width, height }).toEqual(leastSize(boxIn(btree, "btree.node").box));
    expect(looseIn(result)).toEqual([]);
  });

  it("puts an end of a line on the edge closest to the pointer, and leaves the other", () => {
    // GIVEN
    const { line, points } = btree.lines[0];
    const target = boxIn(btree, line.to);
    const pointer = { x: target.x - 50, y: target.y + target.height / 2 };
    const last = points.at(-1)!;

    // WHEN
    const by = { x: pointer.x - last.x, y: pointer.y - last.y };
    const result = moved(btree, { kind: "end", id: line.id, isFirst: false }, by);

    // THEN
    expect(result.lines[0].points[0]).toEqual(points[0]);
    expect(result.lines[0].points.at(-1)).toEqual({ x: target.x, y: pointer.y });
  });

  it("moves a label alone", () => {
    // GIVEN
    const { line, points, label } = btree.lines.find((one) => one.label !== undefined)!;

    // WHEN
    const result = moved(btree, { kind: "label", id: line.id }, { x: 7, y: -3 });

    // THEN
    const after = result.lines.find((one) => one.line.id === line.id);
    expect(after?.points).toEqual(points);
    expect(after?.label).toEqual({ ...label, x: label!.x + 7, y: label!.y - 3 });
  });
});

describe("arranged", () => {
  const arrangement = bounded(moved(btree, { kind: "box", id: "btree.index" }, { x: -300, y: 100 }));

  it("puts everything where it was kept", () => {
    // GIVEN
    const saved = savedOf(arrangement);

    // WHEN
    const result = arranged(btree, saved);

    // THEN
    expect(savedOf(result)).toEqual(saved);
  });

  it("puts what the model got since then apart from the others, with its lines", () => {
    // GIVEN: an arrangement from before the model had nodes
    const saved = savedOf(arrangement);
    const { "btree.node": _node, ...boxes } = saved.boxes;

    // WHEN
    const result = arranged(btree, { ...saved, boxes });

    // THEN
    const node = boxIn(result, "btree.node");
    const above = result.boxes.filter(({ box }) => !isFrameLike(box) && box.id !== "btree.node");
    expect(above.filter(({ y, height }) => y + height > node.y)).toEqual([]);
    expect(looseIn(result)).toEqual([]);
    expect(spilledIn(result)).toEqual([]);
  });
});

describe("arrangement.json", () => {
  it("has a place for every box and line of the diagrams in it, and for nothing else", () => {
    // GIVEN
    const diagrams = Object.entries(kept as Record<string, Arrangement>).flatMap(([module, arrangement]) =>
      Object.entries(arrangement).map(([key, saved]) => {
        const { placed } = drawingIn(drawings[module], key === keyOf(undefined) ? undefined : key);
        return { placed, boxes: saved?.boxes ?? {}, lines: saved?.lines ?? {} };
      }),
    );

    // WHEN
    const ids = diagrams.map(({ boxes, lines }) => [Object.keys(boxes).sort(), Object.keys(lines).sort()]);
    const loose = diagrams.flatMap(({ placed, ...saved }) => looseIn(arranged(placed, saved)));

    // THEN
    expect(ids).toEqual(
      diagrams.map(({ placed }) => [
        placed.boxes.map(({ box }) => box.id).sort(),
        placed.lines.map(({ line }) => line.id).sort(),
      ]),
    );
    expect(loose).toEqual([]);
  });
});
