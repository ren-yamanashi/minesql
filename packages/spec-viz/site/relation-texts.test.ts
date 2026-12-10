import { stringify } from "yaml";
import { describe, expect, it } from "vite-plus/test";
import { relationTexts } from "./relation-fixture.test-helper.ts";
import { parseRelationTexts } from "./relation-texts.ts";

const yaml = (document: unknown) => stringify(document);

describe("parseRelationTexts", () => {
  it("reads the texts and section IDs of each part of the page, and a title without a value as empty", () => {
    // GIVEN: input(string)
    const document = {
      ...relationTexts,
      details: {
        ...relationTexts.details,
        classes: { ...relationTexts.details.classes, titles: { "b.md#Row": null } },
      },
    };

    // WHEN
    const result = parseRelationTexts(yaml(document), "protocol.yaml");

    // THEN
    expect(result).toEqual({
      ...relationTexts,
      details: { ...relationTexts.details, classes: { ...relationTexts.details.classes, titles: { "b.md#Row": "" } } },
    });
  });

  it("reads a missing list of the sections not shown as an empty list", () => {
    // GIVEN: input(string)
    const { unshown: _, ...document } = relationTexts;

    // WHEN
    const result = parseRelationTexts(yaml(document), "protocol.yaml");

    // THEN
    expect(result.unshown).toEqual({});
  });

  it("reads a main flow without next as one without the buttons", () => {
    // GIVEN: input(string)
    const { next: _, ...flow } = relationTexts.inside.flow;
    const document = { ...relationTexts, inside: { ...relationTexts.inside, flow } };

    // WHEN
    const result = parseRelationTexts(yaml(document), "protocol.yaml");

    // THEN
    expect(result.inside.flow).toEqual(flow);
    expect("next" in result.inside.flow).toBe(false);
  });

  it("fails without reading the YAML when next of the main flow lacks the text of a button", () => {
    // GIVEN: input(string)
    const { flow } = relationTexts.inside;
    const document = {
      ...relationTexts,
      inside: { ...relationTexts.inside, flow: { ...flow, next: { ...flow.next, back: undefined } } },
    };

    // WHEN
    const result = () => parseRelationTexts(yaml(document), "protocol.yaml");

    // THEN
    expect(result).toThrow("protocol.yaml inside flow next back: not a string");
  });

  it("reads the titles of the drawings of ranges by their files", () => {
    // GIVEN: input(string)
    const document = { ...relationTexts, ranges: { "protocol/f.md": "フレームの区切り" } };

    // WHEN
    const result = parseRelationTexts(yaml(document), "protocol.yaml");

    // THEN
    expect(result.ranges).toEqual({ "protocol/f.md": "フレームの区切り" });
  });

  it.each([
    ["知らないキー", { ...relationTexts, flows: {} }, "protocol.yaml: unknown keys flows"],
    [
      "部分の見出しがない",
      { ...relationTexts, why: { ...relationTexts.why, heading: undefined } },
      "protocol.yaml why heading: not a string",
    ],
    [
      "対比表の行の値がリストでない",
      {
        ...relationTexts,
        why: { ...relationTexts.why, comparison: { ...relationTexts.why.comparison, rows: { 解釈: "a" } } },
      },
      "protocol.yaml why comparison rows 解釈: not a list",
    ],
    [
      "細部の節がリストでない",
      { ...relationTexts, details: { ...relationTexts.details, sections: {} } },
      "protocol.yaml details sections: not a list",
    ],
    ["関連の ID がない", { ...relationTexts, relation: undefined }, "protocol.yaml relation: not a string"],
  ])("%s YAML を読まずに失敗する", (_, document, message) => {
    // WHEN
    const result = () => parseRelationTexts(yaml(document), "protocol.yaml");

    // THEN
    expect(result).toThrow(message);
  });
});
