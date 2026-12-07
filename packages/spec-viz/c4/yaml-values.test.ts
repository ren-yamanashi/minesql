import { describe, expect, it } from "vite-plus/test";
import { entries, isRecord, text, textList, textMapping } from "./yaml-values.ts";

describe("entries", () => {
  it("reads each entry with the reader, and throws for an entry that is not a mapping or has an unknown key", () => {
    // GIVEN
    const read = (entry: Record<string, unknown>, at: string) => `${at}=${String(entry["a"])}`;

    // WHEN
    // THEN
    expect(entries({ x: { a: 1 } }, "w", ["a"], read)).toEqual({ x: "w x=1" });
    expect(() => entries({ x: 1 }, "w", ["a"], read)).toThrow("w x: not a mapping");
    expect(() => entries({ x: { b: 1 } }, "w", ["a"], read)).toThrow("w x: unknown keys b");
  });
});

describe("text and textList", () => {
  it("read a string and a list of strings, and name the value that is not one", () => {
    // WHEN
    // THEN
    expect([text("a", "w"), textList(["a", "b"], "w")]).toEqual(["a", ["a", "b"]]);
    expect(() => text(1, "w")).toThrow("w: not a string");
    expect(() => textList("a", "w")).toThrow("w: not a list");
    expect(() => textList(["a", 1], "w")).toThrow("w 1: not a string");
  });
});

describe("textMapping", () => {
  it("reads a mapping to strings, a key without a value as no text, and no mapping as an empty one", () => {
    // WHEN
    // THEN
    expect(textMapping({ a: "x", b: null }, "w")).toEqual({ a: "x", b: "" });
    expect(textMapping(undefined, "w")).toEqual({});
    expect(() => textMapping(["a"], "w")).toThrow("w: not a mapping");
    expect(() => textMapping({ a: 1 }, "w")).toThrow("w: the text of a is not a string");
  });
});

describe("isRecord", () => {
  it("is true for a mapping only", () => {
    // WHEN
    // THEN
    expect([isRecord({}), isRecord([]), isRecord(null), isRecord("a")]).toEqual([true, false, false, false]);
  });
});
