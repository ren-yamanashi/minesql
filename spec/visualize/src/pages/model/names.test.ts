import { readFileSync } from "node:fs";
import { describe, expect, it } from "vite-plus/test";
import { models } from "../../model/model";
import { collectionName, fieldName, isKeyed, valueName } from "./names";

const schema = readFileSync(new URL("../../../../model/schema.cue", import.meta.url), "utf8");

/** The fields of the schema with the rest of their line. A name that starts with `_` is a check of the schema. */
const fields = [...schema.matchAll(/^\t+([a-zA-Z]\w*)\??:(.*)$/gm)].map(([, name, rest]) => ({ name, rest }));

/** Inside `links` and `source`, which the page shows as the connections and as the lines of the specification. */
const SHOWN_ELSEWHERE = ["links", "source", "as", "section"];
/** Of the module, which is no item. */
const OF_MODULE = ["file"];

describe("collectionName", () => {
  it("names every collection of every model in Japanese", () => {
    // GIVEN
    const collections = Object.values(models).flatMap((model) => Object.keys(model));

    // WHEN
    const unnamed = collections.filter((name) => name !== "module" && collectionName(name) === undefined);

    // THEN
    expect(unnamed).toEqual([]);
  });
});

describe("fieldName", () => {
  it("names every field of the schema in Japanese", () => {
    // GIVEN
    const names = fields.map(({ name }) => name).filter((name) => ![...SHOWN_ELSEWHERE, ...OF_MODULE].includes(name));

    // WHEN
    const unnamed = [...new Set(names)].filter((name) => fieldName(name) === undefined);

    // THEN
    expect(names.length).toBeGreaterThan(100);
    expect(unnamed).toEqual([]);
  });

  it("names a field by what the field that holds it is about", () => {
    // WHEN
    const names = [fieldName("on"), fieldName("on", "latches"), fieldName("at", "fields"), fieldName("at", "latches")];

    // THEN
    expect(names).toEqual(["場面", "対象", "位置", "取る時点"]);
  });
});

describe("valueName", () => {
  it("names every word that the schema lists for a field in Japanese", () => {
    // GIVEN
    const listed = fields
      .filter(({ name }) => !SHOWN_ELSEWHERE.includes(name))
      .flatMap(({ name, rest }) => [...rest.matchAll(/"([a-z][a-z-]*)"/g)].map(([, word]) => [name, word]));

    // WHEN
    const unnamed = listed.filter(([name, word]) => valueName(name, word) === undefined);

    // THEN
    expect(listed.length).toBeGreaterThan(40);
    expect(unnamed).toEqual([]);
  });

  it("names a truth value, and no value that the schema does not list", () => {
    // WHEN
    const names = [valueName("does", false), valueName("differsFromMySQL", true), valueName("mode", "X")];

    // THEN
    expect(names).toEqual(["いいえ", "項目の全体", undefined]);
  });
});

describe("isKeyed", () => {
  it("is true for the fields whose value the model gives its own names", () => {
    // WHEN
    const keyed = ["steps", "kinds", "attributes", "flags", "cases", undefined].map(isKeyed);

    // THEN
    expect(keyed).toEqual([true, true, true, true, false, false]);
  });
});
