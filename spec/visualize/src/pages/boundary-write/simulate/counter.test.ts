import { describe, expect, it } from "vite-plus/test";
import { MAX_VALUE } from "../server";
import { firstValue, formulaOf, nextCounter } from "./counter";

describe("firstValue", () => {
  it("takes the counter as it is with the increment 1", () => {
    // GIVEN
    const [counter, offset, increment] = [5, 1, 1];

    // WHEN
    const first = firstValue(counter, offset, increment);

    // THEN
    expect(first).toEqual({ value: 5, part: "cases.1" });
  });

  it("rounds the counter up to the values that the offset and the increment give", () => {
    // GIVEN
    const counters = [5, 21, 3];
    const offsets = [1, 1, 5];

    // WHEN
    const firsts = counters.map((counter, at) => firstValue(counter, offsets[at], 10));

    // THEN
    expect(firsts).toEqual([
      { value: 11, part: "otherwise" },
      { value: 21, part: "otherwise" },
      { value: 5, part: "otherwise" },
    ]);
  });

  it("takes the counter as it is where the rounded value reaches the largest value of the column", () => {
    // GIVEN
    const counter = MAX_VALUE - 3;

    // WHEN
    const first = firstValue(counter, 1, 10);

    // THEN
    expect(first).toEqual({ value: counter, part: "cases.2" });
  });

  it("takes the counter as it is where the rounded value is exactly the largest value of the column", () => {
    // GIVEN
    const counter = MAX_VALUE - 3;

    // WHEN
    const first = firstValue(counter, 7, 10);

    // THEN
    expect(first).toEqual({ value: counter, part: "cases.2" });
  });
});

describe("formulaOf", () => {
  it("gives the numbers of the examples of the specification", () => {
    // GIVEN
    const threeRows = [5, 1, 1, 3] as const;
    const byTen = [11, 1, 10, 1] as const;

    // WHEN
    const formulas = [formulaOf(...threeRows), formulaOf(...byTen)];

    // THEN
    expect(formulas).toEqual([
      { expression: "⌊(5 − 1) / 1⌋ × 1 + 3 × 1 + 1", result: 8 },
      { expression: "⌊(11 − 1) / 10⌋ × 10 + 1 × 10 + 1", result: 21 },
    ]);
  });

  it("calculates with the offset 0 where the offset is larger than the wanted count times the increment", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [20, 15, 10, 1];

    // WHEN
    const formula = formulaOf(first, offset, increment, wanted);

    // THEN
    expect(formula).toEqual({ expression: "⌊(20 − 0) / 10⌋ × 10 + 1 × 10 + 0", result: 30 });
  });

  it("subtracts the first value from the offset where the first value is the smaller one", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [3, 5, 1, 10];

    // WHEN
    const formula = formulaOf(first, offset, increment, wanted);

    // THEN
    expect(formula).toEqual({ expression: "⌊(5 − 3) / 1⌋ × 1 + 10 × 1 + 5", result: 17 });
  });
});

describe("nextCounter", () => {
  it("gives the result of the formula where no case of the largest value holds", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [5, 1, 1, 3];

    // WHEN
    const next = nextCounter(first, offset, increment, wanted);

    // THEN
    expect(next).toEqual({ value: 8, part: "otherwise" });
  });

  it("gives the largest value where the room up to it is not larger than the wanted count times the increment", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [MAX_VALUE - 5, 1, 10, 1];

    // WHEN
    const next = nextCounter(first, offset, increment, wanted);

    // THEN
    expect(next).toEqual({ value: MAX_VALUE, part: "cases.1" });
  });

  it("gives the largest value where the room up to it is exactly the wanted count times the increment", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [MAX_VALUE - 11, 1, 10, 1];

    // WHEN
    const next = nextCounter(first, offset, increment, wanted);

    // THEN
    expect(next).toEqual({ value: MAX_VALUE, part: "cases.1" });
  });

  it("gives the largest value where twice the offset reaches it", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [5, 1073741824, 1, 1];

    // WHEN
    const next = nextCounter(first, offset, increment, wanted);

    // THEN
    expect(next).toEqual({ value: MAX_VALUE, part: "cases.2" });
  });

  it("gives the largest value where only the result of the formula is over it", () => {
    // GIVEN
    const [first, offset, increment, wanted] = [1, 1000000000, 500000000, 2];

    // WHEN
    const next = nextCounter(first, offset, increment, wanted);

    // THEN
    expect(formulaOf(first, offset, increment, wanted).result).toBe(2500000000);
    expect(next).toEqual({ value: MAX_VALUE, part: "cases.3" });
  });
});
