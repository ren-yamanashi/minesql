import { describe, expect, it } from "vite-plus/test";
import { controlPoints } from "./drawio-route.ts";
import type { Box, DrawioEdge, Point } from "./drawio.ts";

const edge = (fields: Partial<DrawioEdge>): DrawioEdge => ({
  cellId: "9",
  source: "1",
  target: "2",
  label: "",
  orthogonal: false,
  waypoints: [],
  ...fields,
});
const upper: Box = { x: 0, y: 0, width: 180, height: 100 };
const lower: Box = { x: 0, y: 200, width: 180, height: 100 };

describe("controlPoints", () => {
  it("puts the exit and the entry 12px outside their sides", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({ exit: { x: 0.5, y: 1, dx: 0, dy: 0 }, entry: { x: 0.5, y: 0, dx: 0, dy: 0 } });

    // GIVEN: output(Point[])
    const expected: Point[] = [
      { x: 90, y: 112 },
      { x: 90, y: 188 },
    ];

    // WHEN
    const result = controlPoints(line, upper, lower);

    // THEN
    expect(result).toEqual(expected);
  });

  it("a curved line passes the draw.io bend points as they are, between the exit and the entry", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({
      exit: { x: 0.5, y: 1, dx: 0, dy: 0 },
      entry: { x: 0, y: 0.1, dx: 0, dy: 0 },
      waypoints: [{ x: 40, y: 140 }],
    });

    // GIVEN: input(Box)
    const target: Box = { x: 100, y: 200, width: 180, height: 100 };

    // WHEN
    const result = controlPoints(line, upper, target);

    // THEN
    expect(result).toEqual([
      { x: 90, y: 112 },
      { x: 40, y: 140 },
      { x: 88, y: 210 },
    ]);
  });

  it("an orthogonal line passes the corners of the orthogonal route through the bend points", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({
      orthogonal: true,
      exit: { x: 0, y: 0.5, dx: 0, dy: 0 },
      entry: { x: 0, y: 0.5, dx: 0, dy: 0 },
      waypoints: [
        { x: -80, y: 50 },
        { x: -80, y: 250 },
      ],
    });

    // WHEN
    const result = controlPoints(line, upper, lower);

    // THEN
    expect(result).toEqual([
      { x: -12, y: 50 },
      { x: -80, y: 50 },
      { x: -80, y: 250 },
      { x: -12, y: 250 },
    ]);
  });

  it("an orthogonal line without bend points passes the corner of the L that leaves the exit's side and enters the entry's side", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({
      orthogonal: true,
      exit: { x: 1, y: 0.7, dx: 0, dy: 0 },
      entry: { x: 0.3, y: 0, dx: 0, dy: 0 },
    });

    // GIVEN: input(Box)
    const target: Box = { x: 300, y: 200, width: 180, height: 100 };

    // WHEN
    const result = controlPoints(line, upper, target);

    // THEN
    expect(result).toEqual([
      { x: 192, y: 70 },
      { x: 354, y: 70 },
      { x: 354, y: 188 },
    ]);
  });

  it("an orthogonal line running along a side has no exit point, and its end without an entry goes straight from the bend point into the box", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({
      orthogonal: true,
      exit: { x: 0.8, y: 1, dx: 0, dy: 0 },
      waypoints: [{ x: 360, y: 100 }],
    });

    // GIVEN: input(Box)
    const target: Box = { x: 360, y: 200, width: 180, height: 100 };

    // WHEN
    const result = controlPoints(line, upper, target);

    // THEN
    expect(result).toEqual([
      { x: 360, y: 100 },
      { x: 360, y: 188 },
    ]);
  });

  it("a line without an exit, an entry or bend points passes the midpoint between the centers of its ends", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({});

    // WHEN
    const result = controlPoints(line, upper, lower);

    // THEN
    expect(result).toEqual([{ x: 90, y: 150 }]);
  });
});
