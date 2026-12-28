import { describe, expect, it } from "vite-plus/test";
import { visible } from "../../../map/view";
import { LEAST_READABLE, openingView, wholeView } from "./opening";

describe("openingView", () => {
  it("shows all of a chart that fits in the window as it is drawn, in the middle", () => {
    // GIVEN
    const world = { x: -10, y: -10, width: 200, height: 100 };
    const port = { width: 400, height: 300 };

    // WHEN
    const view = openingView(world, port, 40);

    // THEN
    expect(view).toEqual({ x: 90, y: 40, scale: 1 });
  });

  it("makes a chart a little wider than the window smaller, to show its whole width", () => {
    // GIVEN
    const world = { x: 0, y: 0, width: 500, height: 100 };
    const port = { width: 450, height: 300 };

    // WHEN
    const view = openingView(world, port, 40);

    // THEN
    expect(view).toEqual({ x: 250, y: 50, scale: 0.9 });
  });

  it("keeps a chart much wider than the window large enough to read, around its first step", () => {
    // GIVEN
    const world = { x: 0, y: 0, width: 1000, height: 100 };
    const port = { width: 400, height: 300 };

    // WHEN
    const view = openingView(world, port, 600);

    // THEN
    expect(view).toEqual({ x: 600, y: 50, scale: LEAST_READABLE });
  });

  it("shows no room beside a wide chart whose first step is near its edge", () => {
    // GIVEN
    const world = { x: 0, y: 0, width: 1000, height: 100 };
    const port = { width: 400, height: 300 };

    // WHEN
    const seen = visible(openingView(world, port, 40), port);

    // THEN
    expect(seen.x).toBe(0);
  });

  it("shows the top of a chart that is higher than the window", () => {
    // GIVEN
    const world = { x: -10, y: -10, width: 200, height: 2000 };
    const port = { width: 400, height: 300 };

    // WHEN
    const seen = visible(openingView(world, port, 40), port);

    // THEN
    expect(seen.y).toBe(-10);
    expect(seen.height).toBe(300);
  });
});

describe("wholeView", () => {
  it("makes a chart that is higher than the window small enough to show all of it", () => {
    // GIVEN
    const world = { x: 0, y: 0, width: 200, height: 1200 };
    const port = { width: 400, height: 300 };

    // WHEN
    const view = wholeView(world, port);

    // THEN
    expect(view).toEqual({ x: 100, y: 600, scale: 0.25 });
  });

  it("does not make a chart larger than it is drawn", () => {
    // GIVEN
    const world = { x: 0, y: 0, width: 200, height: 100 };
    const port = { width: 400, height: 300 };

    // WHEN
    const view = wholeView(world, port);

    // THEN
    expect(view).toEqual({ x: 100, y: 50, scale: 1 });
  });
});
