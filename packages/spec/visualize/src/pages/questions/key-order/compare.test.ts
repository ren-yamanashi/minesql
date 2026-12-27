import { describe, expect, it } from "vite-plus/test";
import { compare, lettersOf } from "./compare";

describe("compare", () => {
  it.each([
    ["途中で違えば、そこで決める", ["7", "b", "9"], ["7", "c", "1"], { sign: "<", at: 1 }],
    ["左が大きければ > を返す", ["61"], ["41"], { sign: ">", at: 0 }],
    ["先に尽きた方を小さいとする", ["a"], ["a", " "], { sign: "<", at: 1 }],
    ["右が先に尽きれば > を返す", ["a", " "], ["a"], { sign: ">", at: 1 }],
    ["最後まで同じなら等しい", ["a", "b"], ["a", "b"], { sign: "=" }],
  ])("%s", (_, left, right, expected) => {
    // WHEN
    const compared = compare(left, right);

    // THEN
    expect(compared).toEqual(expected);
  });
});

describe("lettersOf", () => {
  it("大文字と小文字、アクセントの違いを無くし、末尾の空白は残す", () => {
    // WHEN
    const letters = lettersOf("CafÉ ");

    // THEN
    expect(letters).toEqual(["c", "a", "f", "e", " "]);
  });
});
