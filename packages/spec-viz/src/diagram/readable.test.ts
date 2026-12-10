import { describe, expect, it } from "vite-plus/test";
import {
  type Box,
  diagramBounds,
  fittedHeight,
  readableViewport,
  readableZoom,
  type RelationLine,
  type Viewport,
} from "./readable.ts";

const bounds: Box = { x: 10, y: 20, width: 1400, height: 1000 };

describe("diagramBounds", () => {
  it("reaches out to the label of a line beyond the nodes", () => {
    // GIVEN: input(Box)
    const nodes: Box = { x: 8, y: 8, width: 980, height: 938 };

    // GIVEN: input(RelationLine)
    const lines: RelationLine[] = [
      {
        points: [
          [572, 187],
          [1127, 839],
        ],
        labelBBox: { x: 1035, y: 511, width: 162, height: 25 },
      },
    ];

    // GIVEN: output(Box)
    const expected: Box = { x: 8, y: 8, width: 1189, height: 938 };

    // WHEN
    const result = diagramBounds(nodes, lines);

    // THEN
    expect(result).toEqual(expected);
  });

  it("reaches out to the points of a line beyond the nodes, above and to the left", () => {
    // GIVEN: input(Box)
    const nodes: Box = { x: 0, y: 0, width: 100, height: 100 };

    // GIVEN: input(RelationLine)
    const lines: RelationLine[] = [
      {
        points: [
          [50, 100],
          [-30, -20],
          [50, 0],
        ],
      },
    ];

    // GIVEN: output(Box)
    const expected: Box = { x: -30, y: -20, width: 130, height: 120 };

    // WHEN
    const result = diagramBounds(nodes, lines);

    // THEN
    expect(result).toEqual(expected);
  });

  it("counts a line by its control points, not its points, when it has them", () => {
    // GIVEN: input(Box)
    const nodes: Box = { x: 0, y: 0, width: 100, height: 100 };

    // GIVEN: input(RelationLine)
    const lines: RelationLine[] = [
      {
        points: [
          [50, 100],
          [300, 50],
          [50, 0],
        ],
        controlPoints: [{ x: 150, y: 50 }],
      },
    ];

    // GIVEN: output(Box)
    const expected: Box = { x: 0, y: 0, width: 150, height: 100 };

    // WHEN
    const result = diagramBounds(nodes, lines);

    // THEN
    expect(result).toEqual(expected);
  });

  it("is the box around the nodes when no line reaches beyond it", () => {
    // GIVEN: input(Box)
    const nodes: Box = { x: 0, y: 0, width: 100, height: 100 };

    // GIVEN: input(RelationLine)
    const lines: RelationLine[] = [
      {
        points: [
          [50, 0],
          [50, 100],
        ],
        labelBBox: { x: 20, y: 40, width: 60, height: 20 },
      },
    ];

    // WHEN
    const result = diagramBounds(nodes, lines);

    // THEN
    expect(result).toEqual(nodes);
  });
});

describe("readableViewport", () => {
  it("when the fitted zoom is below the readable zoom, puts the top of the diagram below the margin at the readable zoom, centered horizontally", () => {
    // GIVEN: input(Viewport)
    const fitted: Viewport = { x: 5, y: 3, zoom: 0.6 };

    // GIVEN: output(Viewport)
    const expected: Viewport = {
      x: (1160 - 1400 * readableZoom) / 2 - 10 * readableZoom,
      y: 24 - 20 * readableZoom,
      zoom: readableZoom,
    };

    // WHEN
    const result = readableViewport(fitted, bounds, 1160, 24);

    // THEN
    expect(result).toEqual(expected);
  });

  it("shows a diagram wider than the pane from its left, after the padding, when asked to", () => {
    // GIVEN: input(Viewport)
    const fitted: Viewport = { x: 5, y: 3, zoom: 0.2 };

    // GIVEN: output(Viewport)
    const expected: Viewport = { x: 24 - 10 * readableZoom, y: 24 - 20 * readableZoom, zoom: readableZoom };

    // WHEN
    const result = readableViewport(fitted, bounds, 343, 24, true);

    // THEN
    expect(result).toEqual(expected);
  });

  it("centers a diagram narrower than the pane even when asked to show it from its left", () => {
    // GIVEN: input(Viewport)
    const fitted: Viewport = { x: 5, y: 3, zoom: 0.6 };

    // GIVEN: output(Viewport)
    const expected: Viewport = {
      x: (1160 - 1400 * readableZoom) / 2 - 10 * readableZoom,
      y: 24 - 20 * readableZoom,
      zoom: readableZoom,
    };

    // WHEN
    const result = readableViewport(fitted, bounds, 1160, 24, true);

    // THEN
    expect(result).toEqual(expected);
  });

  it("centers across the diagram with the label of a line beyond its nodes, so that the label is inside the pane", () => {
    // GIVEN: input(Viewport)
    const fitted: Viewport = { x: 5, y: 3, zoom: 0.6 };

    // GIVEN: input(Box)
    const nodes: Box = { x: 8, y: 8, width: 980, height: 938 };

    // GIVEN: input(RelationLine)
    const lines: RelationLine[] = [
      {
        points: [
          [572, 187],
          [1127, 839],
        ],
        labelBBox: { x: 1035, y: 511, width: 162, height: 25 },
      },
    ];

    // GIVEN: output(Viewport)
    const expected: Viewport = {
      x: (958 - 1189 * readableZoom) / 2 - 8 * readableZoom,
      y: 24 - 8 * readableZoom,
      zoom: readableZoom,
    };

    // WHEN
    const result = readableViewport(fitted, diagramBounds(nodes, lines), 958, 24);

    // THEN
    expect(result).toEqual(expected);
    expect((result?.x ?? 0) + 1197 * readableZoom).toBeLessThanOrEqual(958);
  });

  it("keeps the fit when the fitted zoom is at or above the readable zoom", () => {
    // GIVEN: input(Viewport)
    const fitted: Viewport = { x: 5, y: 3, zoom: readableZoom };

    // WHEN
    const result = readableViewport(fitted, bounds, 1160, 24);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("fittedHeight", () => {
  it("is the diagram's height at the zoom that fits it across the pane, with the padding above and below", () => {
    // WHEN
    const result = fittedHeight({ x: 0, y: 0, width: 1000, height: 400 }, 848, 24);

    // THEN
    expect(result).toBe(400 * 0.8 + 48);
  });

  it("is the diagram's height at zoom 1 when the pane is wider than the diagram", () => {
    // WHEN
    const result = fittedHeight({ x: 0, y: 0, width: 300, height: 200 }, 960, 24);

    // THEN
    expect(result).toBe(200 + 48);
  });

  it("is the diagram's height at the readable zoom when the zoom that fits it across is below that", () => {
    // WHEN
    const result = fittedHeight({ x: 0, y: 0, width: 1400, height: 700 }, 375, 24);

    // THEN
    expect(result).toBe(Math.ceil(700 * readableZoom + 48));
  });
});
