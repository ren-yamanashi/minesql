import { describe, expect, it } from "vite-plus/test";
import { flushList, lruList } from "./scenario-fixture.test-helper.ts";
import { checkListScenario, isRun, listState, listWords } from "./scenario-list.ts";

describe("listState", () => {
  it.each([
    ["a list counted in blocks with a divider", lruList],
    ["a list of pages with their tags", flushList],
  ])("reads %s", (_name, form) => {
    // GIVEN
    const values = form.states.map((state) => JSON.parse(JSON.stringify(state)) as unknown);

    // WHEN
    const result = values.map((value, index) => listState(value, `state ${index}`));

    // THEN
    expect(result).toEqual(form.states);
  });

  it("throws for a count that is no whole number above 0 and for a counted item with other keys", () => {
    // WHEN
    // THEN
    expect(() => listState({ items: [{ count: 0 }] }, "s")).toThrow("s items 0 count: not a whole number above 0");
    expect(() => listState({ items: [{ count: 1.5 }] }, "s")).toThrow("s items 0 count");
    expect(() => listState({ items: [{ count: "3" }] }, "s")).toThrow("s items 0 count");
    expect(() => listState({ items: [{ count: 3, name: "A" }] }, "s")).toThrow("s items 0: unknown keys name");
  });

  it("throws for a divider out of the list, two boxes that are one, and items that are not a list", () => {
    // WHEN
    // THEN
    expect(() => listState({ items: [{ name: "A" }], divider: 2 }, "s")).toThrow(
      "s divider: not a place in the list (0 to 1)",
    );
    expect(() => listState({ items: [{ name: "A" }], divider: -1 }, "s")).toThrow("s divider");
    expect(() => listState({ items: [{ name: "A" }, { count: 2 }, { name: "A" }] }, "s")).toThrow(
      "s items: more than one box is A",
    );
    expect(() => listState({ items: {} }, "s")).toThrow("s items: not a list of items");
  });
});

describe("isRun", () => {
  it("tells counted items from a box", () => {
    // WHEN
    const result = [isRun({ count: 3 }), isRun({ name: "A" })];

    // THEN
    expect(result).toEqual([true, false]);
  });
});

describe("listWords", () => {
  it("reads the head and the tail, and the other words written", () => {
    // WHEN
    const result = [listWords(lruList.words, "w"), listWords({ head: "先頭", tail: "末尾" }, "w")];

    // THEN
    expect(result).toEqual([lruList.words, { head: "先頭", tail: "末尾" }]);
  });

  it("throws for no tail, an unknown word, and parts that are not two names", () => {
    // WHEN
    // THEN
    expect(() => listWords({ head: "先頭" }, "w")).toThrow("w: no tail");
    expect(() => listWords({ head: "先頭", tail: "末尾", top: "x" }, "w")).toThrow("w: unknown keys top");
    for (const parts of [["New"], ["New", "Old", "Free"], ["New", 1], "New"]) {
      expect(() => listWords({ head: "先頭", tail: "末尾", parts }, "w")).toThrow(
        "w parts: not the names of the two parts",
      );
    }
  });
});

describe("checkListScenario", () => {
  it("passes the states of each form", () => {
    // WHEN
    // THEN
    for (const { words, states } of [lruList, flushList]) {
      const [start, ...steps] = states;
      if (start) expect(() => checkListScenario(words, start, steps, "m")).not.toThrow();
    }
  });

  it("throws for counted items without a unit, a divider without its word and an empty list without its word", () => {
    // GIVEN
    const words = { head: "先頭", tail: "末尾" };

    // WHEN
    // THEN
    expect(() => checkListScenario(words, { items: [{ count: 2 }] }, [], "m")).toThrow(
      "m: items are counted, but the words have no unit",
    );
    expect(() =>
      checkListScenario(words, { items: [{ name: "A" }] }, [{ items: [{ name: "A" }], divider: 0 }], "m"),
    ).toThrow("m: a state has a divider, but the words have no divider");
    expect(() => checkListScenario(words, { items: [] }, [], "m")).toThrow(
      "m: a state is empty, but the words have no empty",
    );
  });

  it("throws for a step whose values are not those of the start", () => {
    // WHEN
    // THEN
    expect(() =>
      checkListScenario(
        lruList.words,
        { items: [{ name: "A" }], values: { a: "1" } },
        [{ items: [{ name: "A" }] }],
        "m",
      ),
    ).toThrow("m steps 0 state: the values are not those of the start");
  });
});
