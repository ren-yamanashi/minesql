import { describe, expect, it } from "vite-plus/test";
import { between, fit, meets, visible, wheelFactor, within, zoomAt } from "./view";

const port = { width: 1000, height: 500 };

describe("fit", () => {
  it("shows the whole box in the part of the window that is not kept free", () => {
    // WHEN
    const seen = visible(fit({ x: 10, y: 20, width: 80, height: 10 }, port, 200), port);

    // THEN
    expect(seen).toEqual({ x: 10, y: 0, width: 100, height: 50 });
  });
});

describe("zoomAt", () => {
  it("keeps the point under the pointer where it is", () => {
    // GIVEN
    const view = { x: 0, y: 0, scale: 1 };

    // WHEN
    const zoomed = zoomAt(view, 2, { x: 100, y: 50 }, [1, 10]);

    // THEN
    expect(zoomed).toEqual({ x: 50, y: 25, scale: 2 });
  });

  it("does not go over the limit", () => {
    // WHEN
    const zoomed = zoomAt({ x: 0, y: 0, scale: 4 }, 5, { x: 0, y: 0 }, [1, 10]);

    // THEN
    expect(zoomed.scale).toBe(10);
  });
});

describe("wheelFactor", () => {
  const wheel = { deltaY: -100, deltaMode: 0, ctrlKey: false, metaKey: false };

  it("zooms in for a wheel turned up, with no key asked for", () => {
    // WHEN
    const factor = wheelFactor(wheel, false);

    // THEN
    expect(factor).toBeGreaterThan(1);
  });

  it("leaves the wheel to scroll where a key is asked for and none is held", () => {
    // WHEN
    const factor = wheelFactor(wheel, true);

    // THEN
    expect(factor).toBeUndefined();
  });

  it.each([
    { name: "the control key", held: { ctrlKey: true } },
    { name: "the command key", held: { metaKey: true } },
  ])("zooms with $name held where a key is asked for", ({ held }) => {
    // WHEN
    const factor = wheelFactor({ ...wheel, ...held }, true);

    // THEN
    expect(factor).toBeGreaterThan(1);
  });

  it("counts a wheel that reports lines as 16 pixels a line", () => {
    // WHEN
    const [lines, pixels] = [
      wheelFactor({ ...wheel, deltaY: 2, deltaMode: 1 }, false),
      wheelFactor({ ...wheel, deltaY: 32 }, false),
    ];

    // THEN
    expect(lines).toBe(pixels);
  });
});

describe("within", () => {
  it("brings the middle of the window back to the picture", () => {
    // WHEN
    const view = within({ x: -5, y: 200, scale: 1 }, { x: 0, y: 0, width: 100, height: 100 });

    // THEN
    expect(view).toEqual({ x: 0, y: 100, scale: 1 });
  });
});

describe("between", () => {
  it.each([
    { name: "another scale", to: { x: 30, y: 40, scale: 8 } },
    { name: "the same scale", to: { x: 30, y: 40, scale: 1 } },
  ])("starts at one view and ends at the other of $name", ({ to }) => {
    // GIVEN
    const from = { x: 0, y: 0, scale: 1 };

    // WHEN
    const [first, last] = [between(from, to, 0), between(from, to, 1)];

    // THEN
    expect(first).toEqual(from);
    expect(last).toEqual(to);
  });
});

describe("meets", () => {
  it("tells whether two boxes share a part", () => {
    // GIVEN
    const box = { x: 0, y: 0, width: 10, height: 10 };

    // WHEN
    const [inside, beside] = [meets(box, { ...box, x: 9 }), meets(box, { ...box, x: 10 })];

    // THEN
    expect([inside, beside]).toEqual([true, false]);
  });
});
