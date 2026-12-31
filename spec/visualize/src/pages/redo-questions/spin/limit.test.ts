import { describe, expect, it } from "vite-plus/test";
import { places } from "../places";
import { limitOf, marksOf, settings } from "./limit";

describe("limitOf", () => {
  it("規則の例は、どれも例のコアの数を使う", () => {
    // GIVEN
    const examples = places.rules.ruleOf("spin-limit")?.examples ?? [];

    // WHEN
    const others = examples.filter(({ given }) => !given.includes(`コアが ${settings.cores} で`));

    // THEN
    expect(examples).toHaveLength(3);
    expect(others).toEqual([]);
  });

  it.each([
    { name: "使用率(1 コア) が 400", usage: 400 / 16, limit: 25000 },
    { name: "使用率(1 コア) が 160", usage: 160 / 16, limit: 160000 },
    { name: "使用率(1 コア) が 50", usage: 50 / 16, limit: 0 },
  ])("規則の例の $name では、上限回数が $limit になる", ({ usage, limit }) => {
    // WHEN
    const actual = limitOf(usage);

    // THEN
    expect(actual).toBe(limit);
  });

  it("使用率(全コア) が上限以上なら、上限回数が 0 になる", () => {
    // GIVEN
    const { high } = marksOf();

    // WHEN
    const actual = [limitOf(high), limitOf(100)];

    // THEN
    expect(actual).toEqual([0, 0]);
  });

  it("使用率(1 コア) が下限のとき、上限回数がいちばん大きい", () => {
    // GIVEN
    const { low, half } = marksOf();

    // WHEN
    const actual = [limitOf(low), limitOf((low + half) / 2), limitOf(half)];

    // THEN
    expect(actual).toEqual([205000, 115000, 25000]);
  });
});
