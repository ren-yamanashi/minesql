import { describe, expect, it } from "vite-plus/test";
import { mixScenes, type Placed, type Scene } from "./layout";

const sceneOf = (records: [string, Placed][]): Scene => ({ nodes: new Map(), records: new Map(records) });

describe("mixScenes", () => {
  it("puts a moved record halfway between its places", () => {
    // GIVEN
    const from = sceneOf([["key:2", { x: 0, y: 0, opacity: 1 }]]);
    const to = sceneOf([["key:2", { x: 10, y: 20, opacity: 1 }]]);

    // WHEN
    const half = mixScenes(from, to, 0.5);

    // THEN
    expect(half.records.get("key:2")).toEqual({ x: 5, y: 10, opacity: 1 });
  });

  it("lets a record that comes in appear from above its place", () => {
    // GIVEN
    const to = sceneOf([["key:2", { x: 10, y: 20, opacity: 1 }]]);

    // WHEN
    const start = mixScenes(sceneOf([]), to, 0).records.get("key:2");

    // THEN
    expect(start).toMatchObject({ x: 10, opacity: 0 });
    expect(start?.y).toBeLessThan(20);
  });
});
