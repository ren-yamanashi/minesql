import { describe, expect, it } from "vite-plus/test";
import { revealDelta, type Span } from "./reveal.ts";

describe("revealDelta", () => {
  it("does not scroll for a span in the view, and scrolls a span above the view or below it just into it", () => {
    // GIVEN: input(Span)
    const view: Span = { top: 100, bottom: 800 };

    // WHEN
    const result = [
      revealDelta({ top: 200, bottom: 300 }, view),
      revealDelta({ top: 40, bottom: 140 }, view),
      revealDelta({ top: 760, bottom: 900 }, view),
    ];

    // THEN
    expect(result).toEqual([0, -60, 100]);
  });

  it("shows a span taller than the view from its top", () => {
    // WHEN
    const result = revealDelta({ top: 300, bottom: 1300 }, { top: 100, bottom: 800 });

    // THEN
    expect(result).toEqual(200);
  });
});
