import { describe, expect, it } from "vite-plus/test";
import { type Place, screenOrder } from "./screen-order.ts";

describe("screenOrder", () => {
  it("orders the rows from the top, and the places in a row from the left", () => {
    // GIVEN: input(Place[])
    const places: Place[] = [
      { top: 300, left: 10 },
      { top: 100, left: 400 },
      { top: 104, left: 50 },
      { top: 20, left: 200 },
    ];

    // WHEN
    const result = screenOrder(places);

    // THEN
    expect(result).toEqual([3, 2, 1, 0]);
  });

  it("puts a place whose top is more than 8px lower in a later row, even when it is further left", () => {
    // GIVEN: input(Place[])
    const places: Place[] = [
      { top: 109, left: 0 },
      { top: 100, left: 500 },
    ];

    // WHEN
    const result = screenOrder(places);

    // THEN
    expect(result).toEqual([1, 0]);
  });
});
