import { describe, expect, it } from "vite-plus/test";
import { nextOffset } from "./offsets";

describe("nextOffset", () => {
  it.each([
    [99, 126, 27],
    [126, 151, 25],
    [151, 112, 65497],
  ])("仕様書の例のとおり、起点 %i から %i へは %i を書く", (origin, next, expected) => {
    // WHEN
    const offset = nextOffset(origin, next);

    // THEN
    expect(offset).toBe(expected);
  });
});
