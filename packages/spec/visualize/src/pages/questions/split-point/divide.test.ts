import { describe, expect, it } from "vite-plus/test";
import { divide } from "./divide";

describe("divide", () => {
  it.each([
    ["右方向", { records: [10, 20, 30, 40], last: 40, key: 50 }, [10, 20, 30, 40], [50], "right"],
    ["左方向", { records: [10, 20, 30, 40], last: 10, key: 5 }, [5], [10, 20, 30, 40], "left"],
    ["どちらでもない", { records: [10, 20, 30, 40], last: 40, key: 25 }, [10, 20, 25], [30, 40], "right"],
  ])("%s の分割で、新しいレコードを含む 2 つのノードを返す", (_, full, left, right, newSide) => {
    // WHEN
    const divided = divide(full);

    // THEN
    expect(divided).toEqual({ left, right, newSide });
  });

  it.each([
    [[10, 20, 30, 40, 50, 60, 70, 80, 90], 90, 100, [10, 20, 30, 40, 50, 60, 70, 80, 90], [100]],
    [[10, 20, 30, 40, 50, 60, 70, 80, 90], 90, 55, [10, 20, 30, 40], [50, 55, 60, 70, 80, 90]],
  ])(
    "仕様書の例 (%j、最後の挿入 %i) に %i を挿入すると、仕様書と同じ位置で分ける",
    (records, last, key, left, right) => {
      // WHEN
      const divided = divide({ records, last, key });

      // THEN
      expect(divided).toEqual({ left, right, newSide: "right" });
    },
  );
});
