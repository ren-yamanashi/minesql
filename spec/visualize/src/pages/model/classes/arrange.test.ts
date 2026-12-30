import { describe, expect, it } from "vite-plus/test";
import { BTREE, inModule } from "../../../model/model";
import { type Arrangement, arranged, bounded, type Grab, moved, savedOf } from "./arrange";
import kept from "./arrangement.json";
import { isFrameLike } from "./graph";
import { framesUnderLines, goesThrough, leastSize, type Placed, type PlacedBox, type Point } from "./layout";
import { isOnEdge } from "./route";
import { draw, drawingIn, keyOf } from "./sheets";
import { graphAt } from "./whole";

const drawing = await draw(graphAt, {});
const btree = drawingIn(drawing, inModule(BTREE, "btree")).placed;
const NODE = inModule(BTREE, "btree.node");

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
    const result = moved(btree, { kind: "corner", id: NODE, isFirst: false }, by);

    // THEN
    const { width, height } = boxIn(result, NODE);
    expect({ width, height }).toEqual(leastSize(boxIn(btree, NODE).box));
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
});

describe("arranged", () => {
  const arrangement = bounded(moved(btree, { kind: "box", id: inModule(BTREE, "btree.index") }, { x: -300, y: 100 }));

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
    const { [NODE]: _node, ...boxes } = saved.boxes;

    // WHEN
    const result = arranged(btree, { ...saved, boxes });

    // THEN
    const node = boxIn(result, NODE);
    const above = result.boxes.filter(({ box }) => !isFrameLike(box) && box.id !== NODE);
    expect(above.filter(({ y, height }) => y + height > node.y)).toEqual([]);
    expect(looseIn(result)).toEqual([]);
    expect(spilledIn(result)).toEqual([]);
  });
});

describe("arrangement.json", () => {
  it("has a place for every box and line of the diagrams in it, and for nothing else", () => {
    // GIVEN
    const diagrams = Object.entries(kept as Arrangement).map(([key, saved]) => {
      const { placed } = drawingIn(drawing, key === keyOf(undefined) ? undefined : key);
      return { placed, boxes: saved?.boxes ?? {}, lines: saved?.lines ?? {} };
    });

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

  it("draws no line over the name of a frame, nor through a box that the line does not join", () => {
    // GIVEN
    const diagrams = Object.entries(kept as Arrangement).map(([key, saved]) =>
      arranged(drawingIn(drawing, key === keyOf(undefined) ? undefined : key).placed, saved),
    );

    // WHEN
    const underLines = diagrams.flatMap(framesUnderLines);
    const crossed = diagrams.flatMap(({ boxes, lines }) =>
      lines.flatMap(({ line, points }) =>
        boxes
          .filter((one) => !isFrameLike(one.box) && one.box.id !== line.from && one.box.id !== line.to)
          .filter((one) => goesThrough(points, one))
          .map(({ box }) => [line.id, box.id]),
      ),
    );

    // THEN
    expect(underLines).toEqual([]);
    expect(crossed).toEqual([]);
  });
});
