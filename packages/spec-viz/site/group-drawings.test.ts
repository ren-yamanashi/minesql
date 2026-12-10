import { describe, expect, it } from "vite-plus/test";
import type { PageFlowGroup } from "./flows.ts";
import { hasDrawings, withoutGroups } from "./group-drawings.ts";

describe("hasDrawings", () => {
  it("finds a drawing in any list of the group, the tables and the sections shown as written among them", () => {
    // GIVEN
    const groups: PageFlowGroup[] = [
      { flows: [], specTables: [{ id: "p.md#1", title: "", at: 7, tables: [] }] },
      { flows: [], prose: [{ id: "p.md#説明", title: "説明", at: 9, nodes: [] }] },
    ];

    // WHEN
    const result = groups.map(hasDrawings);

    // THEN
    expect(result).toEqual([true, true]);
  });

  it("finds a class diagram of models/ among the drawings of the group", () => {
    // WHEN
    const result = hasDrawings({ flows: [], classes: [{ id: "m/classes.md", at: 3 }] });

    // THEN
    expect(result).toBe(true);
  });

  it("finds no drawing in a group of empty lists, notes and joins", () => {
    // GIVEN
    const group: PageFlowGroup = { part: "部品", flows: [], sequences: [], notes: { a: [] }, joins: [] };

    // WHEN
    const result = hasDrawings(group);

    // THEN
    expect(result).toBe(false);
  });
});

describe("withoutGroups", () => {
  const note = (text: string) => ({ text, children: [] });
  const prose = (id: string) => [{ id, title: "", at: 1, nodes: [] }];

  it("passes the notes of a group left out to the groups that draw them, and the rest and its joins to its heir", () => {
    // GIVEN
    const join = { id: "j", from: "a", to: "b", title: "" } as never;
    const groups: PageFlowGroup[] = [
      { flows: [], prose: prose("a"), notes: { a: [note("a")] } },
      { flows: [], notes: { a: [note("a, left out")], b: [note("b")], gone: [note("gone")] }, joins: [join] },
      { flows: [], prose: prose("b") },
    ];

    // WHEN
    const result = withoutGroups(groups, [1], () => 2);

    // THEN
    expect(result).toEqual([
      { flows: [], prose: prose("a"), notes: { a: [note("a"), note("a, left out")] } },
      { flows: [], prose: prose("b"), notes: { b: [note("b")], gone: [note("gone")] }, joins: [join] },
    ]);
  });

  it("returns a group kept that takes nothing from the groups left out as it is", () => {
    // GIVEN
    const kept: PageFlowGroup = { part: "部品", flows: [], prose: prose("a") };

    // WHEN
    const result = withoutGroups([kept, { flows: [] }], [1], () => 0);

    // THEN
    expect(result[0]).toBe(kept);
  });
});
