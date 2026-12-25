import { describe, expect, it } from "vite-plus/test";
import { refText, sourceText } from "./panel-text";
import { structureModel } from "./structure-model";

describe("sourceText", () => {
  it("gives the section and the lines of each source of a relation", () => {
    // GIVEN: a relation that cites one section, and one that cites two
    const one = { section: "構成要素", lines: [77] };
    const two = [
      { section: "構成要素", lines: [44] },
      { section: "ノード", lines: [177, 183] },
    ];

    // WHEN
    const texts = [sourceText(one), sourceText(two)];

    // THEN
    expect(texts).toEqual(["「構成要素」 77 行", "「構成要素」 44 行 / 「ノード」 177、183 行"]);
  });

  it("has a line for every relation of the model", () => {
    // GIVEN
    const relations = Object.values(structureModel.relations);

    // WHEN
    const texts = relations.map((relation) => sourceText(relation.source));

    // THEN
    expect(texts.filter((text) => !/\d+ 行$/.test(text))).toEqual([]);
  });
});

describe("refText", () => {
  it("names the kind of a ref to a module in words, with the target as the model has it", () => {
    // GIVEN
    const ref = { kind: "module", target: "011_storage/002_page" };

    // WHEN
    const text = refText(ref);

    // THEN
    expect(text).toBe("モジュール: 011_storage/002_page");
  });

  it("keeps the kind as the model has it when there is no word for it", () => {
    // GIVEN
    const ref = { kind: "other", target: "X-1" };

    // WHEN
    const text = refText(ref);

    // THEN
    expect(text).toBe("other: X-1");
  });
});
