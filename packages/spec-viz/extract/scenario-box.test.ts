import { describe, expect, it } from "vite-plus/test";
import { boxId, checkSameValues, readBoxes, readValues, readWords } from "./scenario-box.ts";

describe("readBoxes", () => {
  it("reads boxes with a name, and an id and tags where written", () => {
    // GIVEN
    const value = [{ name: "`tmp`", id: "a", tags: ["元の名前 `a`"] }, { name: "T2" }];

    // WHEN
    const result = readBoxes(value, "w");

    // THEN
    expect(result).toEqual([{ name: "`tmp`", id: "a", tags: ["元の名前 `a`"] }, { name: "T2" }]);
  });

  it("throws for a box without a name, an unknown key, an empty list of tags, and two boxes that are one", () => {
    // WHEN
    // THEN
    expect(() => readBoxes([{ id: "a" }], "w")).toThrow("w 0: no name");
    expect(() => readBoxes([{ name: "a", status: "x" }], "w")).toThrow("w 0: unknown keys status");
    expect(() => readBoxes([{ name: "a", tags: [] }], "w")).toThrow("w 0 tags: an empty list");
    expect(() => readBoxes([{ name: "a" }, { name: "b", id: "a" }], "w")).toThrow("w: more than one box is a");
    expect(() => readBoxes({ name: "a" }, "w")).toThrow("w: not a list of boxes");
  });
});

describe("boxId", () => {
  it("is the id of a box, or its name when it has none", () => {
    // WHEN
    const result = [boxId({ name: "`tmp`", id: "a" }), boxId({ name: "T2" })];

    // THEN
    expect(result).toEqual(["a", "T2"]);
  });
});

describe("readWords", () => {
  it("reads the required words and the optional ones written", () => {
    // WHEN
    const result = readWords({ head: "先頭", empty: "空" }, ["head"], ["empty", "added"], "w");

    // THEN
    expect(result).toEqual({ head: "先頭", empty: "空" });
  });

  it("throws for a missing required word, an unknown word and a word that is not a text", () => {
    // WHEN
    // THEN
    expect(() => readWords({}, ["head"], [], "w")).toThrow("w: no head");
    expect(() => readWords({ head: "a", top: "b" }, ["head"], [], "w")).toThrow("w: unknown keys top");
    expect(() => readWords({ head: 1 }, ["head"], [], "w")).toThrow("w head: not a string");
  });
});

describe("readValues", () => {
  it("reads the values in the order written, and throws for an empty mapping or a value that is not a text", () => {
    // WHEN
    const result = readValues({ フリーリスト: "8192", 追い出した回数: "0" }, "w");

    // THEN
    expect(Object.entries(result)).toEqual([
      ["フリーリスト", "8192"],
      ["追い出した回数", "0"],
    ]);
    expect(() => readValues({}, "w")).toThrow("w: not a mapping of values");
    expect(() => readValues({ a: 1 }, "w")).toThrow("w a: not a string");
  });
});

describe("checkSameValues", () => {
  it("passes steps that name the values of the start in its order", () => {
    // WHEN
    // THEN
    expect(() => checkSameValues({ values: { a: "1", b: "2" } }, [{ values: { a: "3", b: "4" } }], "w")).not.toThrow();
    expect(() => checkSameValues({}, [{}], "w")).not.toThrow();
  });

  it("throws for a step that leaves out a value, adds one or names them in another order", () => {
    // GIVEN
    const start = { values: { a: "1", b: "2" } };

    // WHEN
    // THEN
    expect(() => checkSameValues(start, [start, { values: { a: "1" } }], "w")).toThrow(
      "w steps 1 state: the values are not those of the start",
    );
    expect(() => checkSameValues({}, [{ values: { a: "1" } }], "w")).toThrow("w steps 0 state");
    expect(() => checkSameValues(start, [{ values: { b: "2", a: "1" } }], "w")).toThrow("w steps 0 state");
  });
});
