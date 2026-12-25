import { describe, expect, it } from "vite-plus/test";
import { layoutModel } from "./layout-model";
import { describe as describeItem, referencesFrom, referencesTo } from "./references";

const layoutIds = Object.keys(layoutModel.layouts);

describe("referencesTo", () => {
  it("puts the items that set the details of the field first", () => {
    // GIVEN
    const field = "長さの配列";

    // WHEN
    const references = referencesTo(layoutModel, "before-origin", field);

    // THEN
    expect(references.map((reference) => reference.refines)).toEqual([true, true, false, false, false]);
    expect(references.every((reference) => reference.collection === "rules")).toBe(true);
  });

  it("names the step of a flow", () => {
    // GIVEN
    const field = "レコード数";

    // WHEN
    const flows = referencesTo(layoutModel, "page-header", field).filter(({ collection }) => collection === "flows");

    // THEN
    expect(flows.map((flow) => flow.href)).toEqual(["#/flows?flow=node-delete&step=count"]);
  });

  it.each(layoutIds)("has a text for every item around %s", (id) => {
    // GIVEN
    const fields = [undefined, ...layoutModel.layouts[id].fields.map((field) => field.name)];

    // WHEN
    const references = fields.flatMap((field) => [
      ...referencesTo(layoutModel, id, field),
      ...referencesFrom(layoutModel, id, field),
    ]);

    // THEN
    expect(references.filter(({ text }) => text === "" || text.includes("undefined"))).toEqual([]);
  });
});

describe("the links of the model", () => {
  it("point only at fields that the layouts have", () => {
    // GIVEN
    const known = new Set(layoutIds.flatMap((id) => layoutModel.layouts[id].fields.map(({ name }) => `${id}/${name}`)));
    const items = [layoutModel.rules, layoutModel.elements, layoutModel.terms, layoutModel.layouts];

    // WHEN
    const named = items
      .flatMap((collection) => Object.values(collection).flatMap((item) => item.links ?? []))
      .filter((link) => link.to.startsWith("layouts.") && link.part !== undefined)
      .map((link) => `${link.to.slice("layouts.".length)}/${link.part?.slice("fields.".length)}`);

    // THEN
    expect(named.filter((name) => !known.has(name))).toEqual([]);
  });
});

describe("describe", () => {
  it("links a rule by the element it is about", () => {
    // GIVEN
    const to = "rules.next-offset";

    // WHEN
    const described = describeItem(layoutModel, to);

    // THEN
    expect(described?.href).toBe("#/rules?element=btree.record&rule=next-offset");
  });

  it("knows nothing about a collection that is not in the model", () => {
    // GIVEN
    const to = "unknown.item";

    // WHEN
    const described = describeItem(layoutModel, to);

    // THEN
    expect(described).toBeUndefined();
  });
});
