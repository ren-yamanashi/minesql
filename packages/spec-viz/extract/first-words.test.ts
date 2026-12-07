import { describe, expect, it } from "vite-plus/test";
import { numberedWords, oneStarting } from "./first-words.ts";

const same = (text: string) => text;

describe("numberedWords", () => {
  it("reads the place after ` @` at the end of the words, and leaves other words as they are", () => {
    // GIVEN: input(words)
    const words = ["手順 @2", "手順", "`a@1` を返す", "手順 @x"];

    // WHEN
    const result = words.map(numberedWords);

    // THEN
    expect(result).toEqual([
      { words: "手順", nth: 2 },
      { words: "手順" },
      { words: "`a@1` を返す" },
      { words: "手順 @x" },
    ]);
  });
});

describe("oneStarting", () => {
  const parts = ["手順", "MySQL での仕様", "手順", "手順は 2 つ", "MineSQL 特有の仕様"];

  it("names the n-th of the parts that start with the words, in the order given", () => {
    // WHEN
    const result = ["手順 @1", "手順 @2", "手順 @3"].map((words) =>
      parts.indexOf(oneStarting(parts, words, same) ?? ""),
    );
    const second = oneStarting(
      parts.map((text, index) => ({ text, index })),
      "手順 @2",
      (part) => part.text,
    );

    // THEN
    expect(result).toEqual([0, 0, 3]);
    expect(second?.index).toBe(2);
  });

  it("names nothing by a number past the parts, or by a number when fewer than two parts start with the words", () => {
    // WHEN
    const result = ["手順 @4", "手順 @0", "MySQL での仕様 @1", "ない @1"].map((words) =>
      oneStarting(parts, words, same),
    );

    // THEN
    expect(result).toEqual([undefined, undefined, undefined, undefined]);
  });

  it("names the one part whose text is the words, or else the one that starts with them, as before", () => {
    // WHEN
    const exact = ["手順は", "MySQL", "Min", "手順"].map((words) => oneStarting(parts, words, same));
    const prefixOnly = oneStarting(["手順", "手順は 2 つ"], "手順", same, false);

    // THEN
    expect(exact).toEqual(["手順は 2 つ", "MySQL での仕様", "MineSQL 特有の仕様", undefined]);
    expect(prefixOnly).toBeUndefined();
  });
});
