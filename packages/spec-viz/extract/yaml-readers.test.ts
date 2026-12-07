import { describe, expect, it } from "vite-plus/test";
import { count, flags, list, only, texts } from "./yaml-readers.ts";

describe("only", () => {
  it("returns a mapping with none but the keys, and throws for another key or a value that is no mapping", () => {
    // WHEN
    // THEN
    expect(only({ a: 1 }, ["a", "b"], "m")).toEqual({ a: 1 });
    expect(() => only({ a: 1, c: 2 }, ["a"], "m")).toThrow("m: unknown keys c");
    expect(() => only([1], ["a"], "m")).toThrow("m: not a mapping");
  });
});

describe("list", () => {
  it("reads each item with its place in the errors, takes no list as none, and throws for a value that is no list", () => {
    // WHEN
    const read = list([1, 2], "m", (item, at) => `${at}=${String(item)}`);

    // THEN
    expect(read).toEqual(["m 0=1", "m 1=2"]);
    expect(list(undefined, "m", () => 1)).toEqual([]);
    expect(() => list("a", "m", () => 1)).toThrow("m: not a list");
  });
});

describe("count", () => {
  it("returns a number of 0 or more, fractions included, and throws for any other value", () => {
    // WHEN
    // THEN
    expect(count(0.25, "m")).toBe(0.25);
    expect(() => count(-1, "m")).toThrow("m: not a number");
    expect(() => count("3", "m")).toThrow("m: not a number");
  });
});

describe("texts and flags", () => {
  it("take the keys the entry has, and throw for a value of another type", () => {
    // GIVEN
    const entry = { name: "a", pale: true, text: 1, dashed: "yes" };

    // WHEN
    // THEN
    expect(texts(entry, ["name", "kind"], "m")).toEqual({ name: "a" });
    expect(flags(entry, ["pale", "repeat"], "m")).toEqual({ pale: true });
    expect(() => texts(entry, ["text"], "m")).toThrow("m text: not a string");
    expect(() => flags(entry, ["dashed"], "m")).toThrow("m dashed: not true or false");
  });
});
