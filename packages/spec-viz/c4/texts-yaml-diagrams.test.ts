import { describe, expect, it } from "vite-plus/test";
import { additionTexts, liftTexts } from "./texts-yaml-diagrams.ts";

describe("additionTexts", () => {
  it("reads the added elements and relations, each with the section that says it", () => {
    // GIVEN
    const value = {
      elements: { CH: { name: "コネクションハンドラー", from: "a.md#開始" } },
      relations: [{ source: "CH", target: "S", label: "開く", from: "a.md#開始" }],
    };

    // WHEN
    const result = additionTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("reads no elements and no relations when the texts leave them out", () => {
    // WHEN
    const result = additionTexts({}, "w");

    // THEN
    expect(result).toEqual({ elements: {}, relations: [] });
  });

  it.each([
    ["x", "w: not a mapping"],
    [{ boxes: {} }, "w: unknown keys boxes"],
    [{ relations: {} }, "w relations: not a list"],
    [{ relations: ["x"] }, "w relations 0: not a mapping"],
    [{ relations: [{ source: "a", target: "b", label: "c", from: "d", at: "e" }] }, "w relations 0: unknown keys at"],
    [{ relations: [{ source: "a", target: "b", label: "c" }] }, "w relations 0 from: not a string"],
    [{ elements: { CH: { name: "n" } } }, "w elements CH from: not a string"],
  ])("throws for %j", (value, message) => {
    // WHEN
    // THEN
    expect(() => additionTexts(value, "w")).toThrow(message);
  });
});

describe("liftTexts", () => {
  it("reads each view's elements, drawn in their own place or in the place of another element", () => {
    // GIVEN
    const value = { storage: ["server.prepare", { "server.session": "ext_s2" }] };

    // WHEN
    const result = liftTexts(value, "w");

    // THEN
    expect(result).toEqual({ storage: { "server.prepare": "server.prepare", "server.session": "ext_s2" } });
  });

  it.each([
    ["x", "w: not a mapping"],
    [{ storage: "a" }, "w storage: not a list"],
    [{ storage: [{ a: "b", c: "d" }] }, "w storage 0: not an fqn or a mapping of one fqn"],
    [{ storage: ["a", { a: "b" }] }, "w storage: a lifted twice"],
  ])("throws for %j", (value, message) => {
    // WHEN
    // THEN
    expect(() => liftTexts(value, "w")).toThrow(message);
  });
});
