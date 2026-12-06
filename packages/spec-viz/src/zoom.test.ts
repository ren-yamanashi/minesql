import { describe, expect, it } from "vite-plus/test";
import { cssTransform, fit, zoomFrame } from "./zoom.ts";

const stage = { width: 1000, height: 600 };
const node = { x: 100, y: 50, width: 200, height: 60 };
const apply = (t: { scale: number; x: number; y: number }, p: { x: number; y: number }) => ({
  x: t.scale * p.x + t.x,
  y: t.scale * p.y + t.y,
});

describe("zoomFrame", () => {
  it("starts from the overview as it is, the detail view hidden at the node's place", () => {
    const frame = zoomFrame(node, stage, 0);
    expect(frame.overview).toEqual({ scale: 1, x: 0, y: 0 });
    expect(frame.overviewOpacity).toBe(1);
    expect(frame.detailOpacity).toBe(0);
    // The detail view's center starts at the node's center.
    const center = apply(frame.detail, { x: 500, y: 300 });
    expect(center.x).toBeCloseTo(200);
    expect(center.y).toBeCloseTo(80);
  });

  it("ends with the node filling the stage at its center and the detail view as it is", () => {
    const frame = zoomFrame(node, stage, 1);
    expect(frame.overview.scale).toBeCloseTo(5);
    const center = apply(frame.overview, { x: 200, y: 80 });
    expect(center.x).toBeCloseTo(500);
    expect(center.y).toBeCloseTo(300);
    expect(frame.detail.scale).toBeCloseTo(1);
    expect(frame.detail.x).toBeCloseTo(0);
    expect(frame.detail.y).toBeCloseTo(0);
    expect(frame.overviewOpacity).toBe(0);
    expect(frame.detailOpacity).toBe(1);
  });

  it("keeps the detail view attached to the overview at every step", () => {
    for (const progress of [0.2, 0.5, 0.8]) {
      const frame = zoomFrame(node, stage, progress);
      const end = zoomFrame(node, stage, 1).overview;
      // A point of the detail view sits where the overview point under it (at the end of the zoom) is now.
      const detailPoint = { x: 123, y: 456 };
      const overviewPoint = {
        x: (detailPoint.x - end.x) / end.scale,
        y: (detailPoint.y - end.y) / end.scale,
      };
      const a = apply(frame.detail, detailPoint);
      const b = apply(frame.overview, overviewPoint);
      expect(a.x).toBeCloseTo(b.x);
      expect(a.y).toBeCloseTo(b.y);
    }
  });
});

describe("cssTransform", () => {
  it("writes a translate followed by a scale", () => {
    expect(cssTransform({ scale: 2, x: 3, y: 4 })).toBe("translate(3px, 4px) scale(2)");
  });
});

describe("fit", () => {
  it("scales the content into the box with a margin and centers it", () => {
    expect(fit({ width: 1000, height: 200 }, { width: 564, height: 400 })).toEqual({
      scale: 0.5,
      x: 32,
      y: 150,
    });
  });

  it("does not magnify small content more than 1.6 times", () => {
    expect(fit({ width: 10, height: 10 }, { width: 1000, height: 1000 }).scale).toBe(1.6);
  });
});
