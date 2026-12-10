import { describe, expect, it } from "vite-plus/test";
import type { PageFlowGroup } from "./flows.ts";
import { hasDrawings } from "./group-drawings.ts";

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
