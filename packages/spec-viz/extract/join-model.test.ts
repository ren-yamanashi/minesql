import { describe, expect, it } from "vite-plus/test";
import { parseJoinModel } from "./join-model.ts";

describe("parseJoinModel", () => {
  it("reads the drawings and the items of to that each item of from lights", () => {
    // GIVEN
    const source = ["joins:", "  from: m/a.md#流れ 2", "  to: s/flow.md", "  items:", "    作った: [CR, CM]"].join(
      "\n",
    );

    // WHEN
    const result = parseJoinModel(source, "models/s/j.md");

    // THEN
    expect(result).toEqual({ from: "m/a.md#流れ 2", to: "s/flow.md", items: { 作った: ["CR", "CM"] } });
  });

  it("reads by, the column whose cells name the items to light", () => {
    // GIVEN
    const source = ["joins:", "  from: m/a.md#流れ", "  to: overview", "  by: 関わるモジュール"].join("\n");

    // WHEN
    const result = parseJoinModel(source, "models/s/j.md");

    // THEN
    expect(result).toEqual({ from: "m/a.md#流れ", to: "overview", by: "関わるモジュール" });
  });

  it.each([
    ["no joins", "links: {}", "joins: not a mapping"],
    ["an unknown key", "joins:\n  from: a\n  to: b\n  by: c\n  title: x", "unknown keys title"],
    ["no from", "joins:\n  to: b\n  by: c", "joins from: not a string"],
    ["an empty to", 'joins:\n  from: a\n  to: ""\n  by: c', "joins to: empty"],
    ["from and to the same", "joins:\n  from: a\n  to: a\n  by: c", "from and to are the same drawing"],
    ["both items and by", "joins:\n  from: a\n  to: b\n  by: c\n  items:\n    x: [y]", "not one of items and by"],
    ["neither items nor by", "joins:\n  from: a\n  to: b", "not one of items and by"],
    ["items that are not a mapping", "joins:\n  from: a\n  to: b\n  items: [x]", "joins items: not a mapping"],
    ["an item lighting nothing", "joins:\n  from: a\n  to: b\n  items:\n    x: []", "items x: not a list with"],
    ["a name that is not words", "joins:\n  from: a\n  to: b\n  items:\n    x: [1]", "items x 0: not a string"],
  ])("throws for %s", (_, source, expected) => {
    // WHEN
    const result = () => parseJoinModel(source, "models/s/j.md");

    // THEN
    expect(result).toThrow(expected);
  });
});
