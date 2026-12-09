import { describe, expect, it } from "vite-plus/test";
import { type Box, fittedHeight, readableViewport, readableZoom, type Viewport } from "./readable.ts";

const bounds: Box = { x: 10, y: 20, width: 1400, height: 1000 };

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
