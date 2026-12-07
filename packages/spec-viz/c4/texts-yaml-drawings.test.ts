import { describe, expect, it } from "vite-plus/test";
import { choiceTexts, classTexts, intervalTexts, wordLists } from "./texts-yaml-drawings.ts";

describe("classTexts", () => {
  it("reads the title, the elements and the described sections of the classes, and the words of the items read", () => {
    // GIVEN: input(unknown)
    const value = { "m/x.md": { title: "関連", elements: { A: "a" }, described: { A: "m/a.md#A" }, read: ["x"] } };

    // WHEN
    const result = classTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("reads no words of read as none, and throws for an unknown key", () => {
    // WHEN
    // THEN
    expect(classTexts({ x: { title: "t", elements: {}, described: {} } }, "w")).toEqual({
      x: { title: "t", elements: {}, described: {}, read: [] },
    });
    expect(() => classTexts({ x: { title: "t", colors: {} } }, "w")).toThrow("w x: unknown keys colors");
  });
});

describe("choiceTexts", () => {
  it("reads the title and the columns of the choice", () => {
    // WHEN
    const result = choiceTexts({ t: { title: "", inputs: ["状態", "値"] } }, "w");

    // THEN
    expect(result).toEqual({ t: { title: "", inputs: ["状態", "値"] } });
  });

  it("reads the first words of the item that says what the table lists", () => {
    // WHEN
    const result = choiceTexts({ t: { title: "", inputs: ["状態"], intro: "次の設定は" } }, "w");

    // THEN
    expect(result).toEqual({ t: { title: "", inputs: ["状態"], intro: "次の設定は" } });
  });
});

describe("intervalTexts", () => {
  it("reads the stages, the repeat and the spans as ranges or points", () => {
    // GIVEN: input(unknown)
    const value = {
      s: {
        title: "上限",
        stages: ["受付", "認証", "待つ"],
        repeat: { from: "認証", to: "待つ" },
        spans: { 接続数: [{ at: "受付" }], 確立: [{ from: "受付", to: "認証" }], アイドル: [{ from: "待つ" }] },
      },
    };

    // WHEN
    const result = intervalTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for a span with both at and from", () => {
    // WHEN
    // THEN
    expect(() =>
      intervalTexts({ s: { title: "", stages: ["a"], spans: { x: [{ at: "a", from: "a" }] } } }, "w"),
    ).toThrow("w s spans x 0: give either at, or from with or without to");
  });
});

describe("wordLists", () => {
  it("reads lists of words keyed by an id", () => {
    // WHEN
    // THEN
    expect(wordLists({ a: ["x", "y"] }, "w")).toEqual({ a: ["x", "y"] });
    expect(() => wordLists({ a: "x" }, "w")).toThrow("w a: not a list");
  });
});
