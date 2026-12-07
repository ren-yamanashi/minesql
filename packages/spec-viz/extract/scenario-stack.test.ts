import { describe, expect, it } from "vite-plus/test";
import { stackState, stackWords } from "./scenario-stack.ts";

const words = {
  top: "内側",
  bottom: "外側",
  empty: "なし",
  pushed: "積んだ",
  popped: "取り出した",
  marked: "失敗状態",
};

describe("stackWords", () => {
  it("reads the words of a stack", () => {
    // WHEN
    const result = stackWords(words, "w");

    // THEN
    expect(result).toEqual(words);
  });

  it("throws for a word left out, an unknown key, and a word that is not a string", () => {
    // GIVEN
    const { marked: _marked, ...short } = words;

    // WHEN
    // THEN
    expect(() => stackWords(short, "w")).toThrow("w marked: not a string");
    expect(() => stackWords({ ...words, left: "x" }, "w")).toThrow("w: unknown keys left");
    expect(() => stackWords({ ...words, top: 1 }, "w")).toThrow("w top: not a string");
    expect(() => stackWords([], "w")).toThrow("w: not a mapping");
  });
});

describe("stackState", () => {
  it("reads the blocks from the bottom, a block without a label as its status only", () => {
    // WHEN
    const result = stackState(
      [
        { label: "no_error", status: "失敗状態でない" },
        { status: "失敗状態" },
        { label: "条件なし", status: "失敗状態" },
      ],
      "s",
    );

    // THEN
    expect(result).toEqual([
      { label: "no_error", status: "失敗状態でない" },
      { status: "失敗状態" },
      { label: "条件なし", status: "失敗状態" },
    ]);
  });

  it("reads an empty stack", () => {
    // WHEN
    const result = stackState([], "s");

    // THEN
    expect(result).toEqual([]);
  });

  it("throws for a state that is not a list, a block without a status, and a block with an unknown key", () => {
    // WHEN
    // THEN
    expect(() => stackState({}, "s")).toThrow("s: not a list of blocks from the bottom");
    expect(() => stackState([{ label: "x" }], "s")).toThrow("s 0 status: not a string");
    expect(() => stackState([{ status: "x", color: "red" }], "s")).toThrow("s 0: unknown keys color");
    expect(() => stackState(["x"], "s")).toThrow("s 0: not a mapping");
  });
});
