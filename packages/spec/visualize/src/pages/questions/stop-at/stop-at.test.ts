import { describe, expect, it } from "vite-plus/test";
import { stopAt } from "./stop-at";

describe("stopAt", () => {
  it.each([
    ["G", 20, 2],
    ["GE", 20, 1],
    ["L", 20, 0],
    ["LE", 20, 1],
    ["G", 25, 2],
    ["GE", 25, 2],
    ["L", 25, 1],
    ["LE", 25, 1],
    ["L", 5, -1],
    ["G", 35, 3],
  ] as const)("仕様書の例のとおり、%s で %i を探すと %i 番目に止まる", (mode, key, expected) => {
    // WHEN
    const at = stopAt(mode, [10, 20, 30], key);

    // THEN
    expect(at).toBe(expected);
  });
});
