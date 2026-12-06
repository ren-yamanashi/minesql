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
  it("出口と入口を、それぞれの辺から 12px 外へ出した点にする", () => {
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

  it("曲線の線は、出口と入口の間で draw.io の折れ点をそのまま通る", () => {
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

  it("直角の線は、折れ点を通る直角の経路の角を通る", () => {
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

  it("折れ点のない直角の線は、出口の辺から出て入口の辺へ入る L 字の角を通る", () => {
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

  it("辺に沿って進む直角の線は出口の点を持たず、入口のない端は折れ点から箱へまっすぐ入る", () => {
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

  it("出口も入口も折れ点もない線は、両端の中心の中点を通る", () => {
    // GIVEN: input(DrawioEdge)
    const line: DrawioEdge = edge({});

    // WHEN
    const result = controlPoints(line, upper, lower);

    // THEN
    expect(result).toEqual([{ x: 90, y: 150 }]);
  });
});
