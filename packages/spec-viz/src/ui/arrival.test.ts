import { describe, expect, it } from "vite-plus/test";
import { drawingAnchor, requestArrival, takeRequestedArrival } from "./arrival.ts";

describe("drawingAnchor", () => {
  it("gives two drawings whose ids differ only in a space and an underscore ids of their own, without spaces", () => {
    // WHEN
    const spaced = drawingAnchor("a.md#SQL 実行 (Sql.StmtExecute)");
    const joined = drawingAnchor("a.md#SQL_実行_(Sql.StmtExecute)");

    // THEN
    expect(spaced).not.toBe(joined);
    expect(spaced).not.toMatch(/\s/);
    expect(spaced.startsWith("drawing-")).toBe(true);
  });
});

describe("takeRequestedArrival", () => {
  it("gives the element asked for once, and nothing after", () => {
    // GIVEN
    requestArrival("drawing-a");

    // WHEN
    const first = takeRequestedArrival();
    const second = takeRequestedArrival();

    // THEN
    expect(first).toBe("drawing-a");
    expect(second).toBeUndefined();
  });

  it("gives the element asked for last when asked twice", () => {
    // GIVEN
    requestArrival("drawing-a");
    requestArrival("drawing-b");

    // WHEN
    const result = takeRequestedArrival();

    // THEN
    expect(result).toBe("drawing-b");
  });
});
