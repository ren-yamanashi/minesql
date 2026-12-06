import { describe, expect, it } from "vite-plus/test";
import { type Box, readableViewport, readableZoom, type Viewport } from "./readable.ts";

const bounds: Box = { x: 10, y: 20, width: 1400, height: 1000 };

describe("readableViewport", () => {
  it("fit した倍率が読める倍率を下回れば、読める倍率で図の上端を余白の下に置き、横は中央に置く", () => {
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

  it("fit した倍率が読める倍率以上なら、fit したままにする", () => {
    // GIVEN: input(Viewport)
    const fitted: Viewport = { x: 5, y: 3, zoom: readableZoom };

    // WHEN
    const result = readableViewport(fitted, bounds, 1160, 24);

    // THEN
    expect(result).toBeUndefined();
  });
});
