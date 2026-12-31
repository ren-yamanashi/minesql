import { describe, expect, it } from "vite-plus/test";
import { sizesOf } from "./sizes";

describe("sizesOf", () => {
  it("上限の大きさのレコード 2 つが、空のノードの空き容量に収まる値を返す", () => {
    // WHEN
    const { space, half, max } = sizesOf();

    // THEN
    expect(half).toBe(space / 2);
    expect(max).toBe(half - 1);
    expect(max * 2).toBeLessThanOrEqual(space);
  });
});
