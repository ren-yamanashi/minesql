import { describe, expect, it } from "vite-plus/test";
import type { PageJoin } from "../../site/joins.ts";
import { lightsOf, litItems, oneLine, withChosen } from "./lit.ts";

const join = (from: string, to: string, lights: PageJoin["lights"]): PageJoin => ({
  id: `${from}-${to}`,
  from,
  to,
  target: "flowchart",
  title: to,
  lights,
});

const joins = [
  join("table", "flow", { "0": [{ key: "CR", label: "作る" }], "1": [{ key: "DR", label: "消す" }] }),
  join("tree", "flow", { plus: [{ key: "DR", label: "消す" }] }),
  join("table", "other", { "0": [{ key: "x", label: "x" }] }),
];

describe("litItems", () => {
  it("lights the items of a drawing that the items chosen in the drawings joined to it name", () => {
    // GIVEN
    const chosen = new Map([
      ["table", "0"],
      ["tree", "plus"],
    ]);

    // WHEN
    const result = litItems(joins, chosen, "flow");

    // THEN
    expect([...result]).toEqual(["CR", "DR"]);
  });

  it("lights nothing while nothing is chosen in the drawings joined to it", () => {
    // GIVEN
    const chosen = new Map([["unjoined", "0"]]);

    // WHEN
    const result = litItems(joins, chosen, "flow");

    // THEN
    expect(result.size).toBe(0);
  });
});

describe("lightsOf", () => {
  it("lists what an item lights in each drawing it is joined to, without the joins it lights nothing in", () => {
    // WHEN
    const result = lightsOf(joins, "table", "1").map(({ join: found, items }) => [found.to, items]);

    // THEN
    expect(result).toEqual([["flow", [{ key: "DR", label: "消す" }]]]);
  });

  it("lists nothing for no item", () => {
    // WHEN
    const result = lightsOf(joins, "table", undefined);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("oneLine", () => {
  it("joins the lines of a label without a space, but with one between Latin words", () => {
    // WHEN
    const result = [
      oneLine("サンプリングした行から<br/>ヒストグラムを作り、<br>保存する"),
      oneLine("Msg_type が Error の<br/>結果の行を返す"),
      oneLine("AUTO<br/>UPDATE"),
    ];

    // THEN
    expect(result).toEqual([
      "サンプリングした行からヒストグラムを作り、保存する",
      "Msg_type が Error の結果の行を返す",
      "AUTO UPDATE",
    ]);
  });
});

describe("withChosen", () => {
  it("changes the item of a drawing, takes it out for none, and keeps the same map when nothing changes", () => {
    // GIVEN
    const chosen = new Map([["table", "0"]]);

    // WHEN
    const changed = withChosen(chosen, "table", "1");
    const taken = withChosen(chosen, "table", undefined);
    const same = withChosen(chosen, "table", "0");

    // THEN
    expect([...changed]).toEqual([["table", "1"]]);
    expect([...taken]).toEqual([]);
    expect(same).toBe(chosen);
  });
});
