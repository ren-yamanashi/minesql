import { describe, expect, it } from "vite-plus/test";
import type { PageFlowGroup } from "../site/flows.ts";
import { type Drawn, groupDrawn, movedGroups } from "./drawing-moves.ts";
import { drawing, note } from "./order-fixture.test-helper.ts";

describe("groupDrawn", () => {
  it("lists the drawings of each group by the ids the texts key them by, with the keys of the texts", () => {
    // GIVEN
    const compare = { id: "d.md#a (compare)", section: "d.md#a", at: 4 } as never;
    const groups: PageFlowGroup[] = [
      { flows: [drawing("d.md#a", 3)], compares: [compare] },
      { flows: [], formulas: [drawing("d.md#b (formula)", 9)] },
    ];

    // WHEN
    const result = groupDrawn(groups);

    // THEN
    expect(result).toEqual([
      { group: 0, list: "flows", index: 0, id: "d.md#a", kind: "flows", at: 3 },
      { group: 0, list: "compares", index: 0, id: "d.md#a", kind: "compare", at: 4 },
      { group: 1, list: "formulas", index: 0, id: "d.md#b", kind: "formulas", at: 9 },
    ]);
  });
});

describe("movedGroups", () => {
  const at = (drawn: Drawn, group: number, place: number) => ({ drawn, group, at: place });

  it("draws a drawing moved in its group at its new place, keeping the keys of the group in their order", () => {
    // GIVEN
    const groups: PageFlowGroup[] = [
      { part: "p", flows: [drawing("a", 3), drawing("b", 9)], notes: { b: [note("b")] } },
    ];
    const [, b] = groupDrawn(groups);
    if (!b) throw new Error("no drawing");

    // WHEN
    const result = movedGroups(groups, [at(b, 0, 2.5)]);

    // THEN
    expect(result).toEqual([{ part: "p", flows: [drawing("a", 3), drawing("b", 2.5)], notes: { b: [note("b")] } }]);
    expect(Object.keys(result[0] ?? {})).toEqual(["part", "flows", "notes"]);
  });

  it("draws a drawing moved to another group there with its notes, leaving out its emptied list and group", () => {
    // GIVEN
    const groups: PageFlowGroup[] = [
      { flows: [drawing("a", 3)], notes: { a: [note("a")], c: [note("c")] } },
      { flows: [], sequences: [drawing("b", 5)] },
      { flows: [drawing("c", 7)], sequences: [drawing("d", 8)] },
    ];
    const [, b, c] = groupDrawn(groups);
    if (!b || !c) throw new Error("no drawing");

    // WHEN
    const result = movedGroups(groups, [at(b, 0, 3.5), at(c, 1, 1)]);

    // THEN
    expect(result).toEqual([
      { flows: [drawing("a", 3)], sequences: [drawing("b", 3.5)], notes: { a: [note("a")] } },
      { flows: [drawing("c", 1)], notes: { c: [note("c")] } },
      { flows: [], sequences: [drawing("d", 8)] },
    ]);
  });

  it("passes the joins and the notes of the other drawings of a group left out to the group its drawing went to", () => {
    // GIVEN
    const join = { id: "j", from: "taken", to: "own", title: "" } as never;
    const groups: PageFlowGroup[] = [
      { flows: [drawing("taken", 3)], notes: { taken: [note("taken")], own: [note("own")] }, joins: [join] },
      { flows: [drawing("own", 9)] },
    ];
    const [taken] = groupDrawn(groups);
    if (!taken) throw new Error("no drawing");

    // WHEN
    const result = movedGroups(groups, [at(taken, 1, 8)]);

    // THEN
    expect(result).toEqual([
      {
        flows: [drawing("own", 9), drawing("taken", 8)],
        notes: { taken: [note("taken")], own: [note("own")] },
        joins: [join],
      },
    ]);
  });

  it("passes the notes of a group left out to the groups that draw their drawings, whichever move comes first", () => {
    // GIVEN
    const join = { id: "j", from: "one", to: "two", title: "" } as never;
    const groups: PageFlowGroup[] = [
      {
        flows: [drawing("a", 3), drawing("b", 4)],
        notes: { a: [note("a")], b: [note("b")], one: [note("one")], two: [note("two")], gone: [note("gone")] },
        joins: [join],
      },
      { flows: [drawing("one", 10)] },
      { flows: [drawing("two", 20)] },
    ];
    const [a, b] = groupDrawn(groups);
    if (!a || !b) throw new Error("no drawing");

    // WHEN
    const bFirst = movedGroups(groups, [at(b, 2, 20.5), at(a, 1, 10.5)]);
    const aFirst = movedGroups(groups, [at(a, 1, 10.5), at(b, 2, 20.5)]);

    // THEN
    const one = { flows: [drawing("one", 10), drawing("a", 10.5)], notes: { a: [note("a")], one: [note("one")] } };
    const two = { flows: [drawing("two", 20), drawing("b", 20.5)], notes: { b: [note("b")], two: [note("two")] } };
    const heir = (group: PageFlowGroup) => ({
      ...group,
      notes: { ...group.notes, gone: [note("gone")] },
      joins: [join],
    });
    expect(bFirst).toEqual([one, heir(two)]);
    expect(aFirst).toEqual([heir(one), two]);
  });

  it("draws a class diagram of models/ among the drawings of its group", () => {
    // GIVEN
    const groups: PageFlowGroup[] = [{ flows: [drawing("a", 3)] }, { flows: [drawing("b", 9)] }];

    // WHEN
    const result = movedGroups(groups, [{ id: "m/classes.md", group: 1, at: 8 }]);

    // THEN
    expect(result).toEqual([
      { flows: [drawing("a", 3)] },
      { flows: [drawing("b", 9)], classes: [{ id: "m/classes.md", at: 8 }] },
    ]);
  });
});
