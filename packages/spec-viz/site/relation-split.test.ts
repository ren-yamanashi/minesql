import { beforeAll, describe, expect, it } from "vite-plus/test";
import type { C4Relation } from "../c4/types.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { RelationSpec } from "../extract/relation-spec.ts";
import { relationDocuments, relationFixture, relationTexts } from "./relation-fixture.test-helper.ts";
import {
  type RelationPageScope,
  relationPlaces,
  type RelationShown,
  splitRelation,
  withPlacedClasses,
} from "./relation-split.ts";
import { relationPage } from "./relations.ts";

const x = "001_protocol/x.md";
const flow = "001_protocol/flow.md";
const reference = "001_protocol/reference/spec.md";
const where = "relations/protocol";

const overviewRelations: C4Relation[] = [
  { id: "client <-> server.conn", source: "client", target: "server.conn", tag: "overview", bidirectional: true },
];
const entry = { name: "プロトコル", description: "規約を定める", dir: "001_protocol" };

const sections: SpecSections = new Map(
  Object.entries(relationDocuments).map(([document, markdown]) => [document, coverageSections(markdown, document)]),
);

/** The relation's page, and its child page of flow.md. */
const pages: RelationPageScope[] = [
  { id: "protocol", owns: (section) => !section.startsWith(`${flow}#`) },
  { id: "protocol/flow", owns: (section) => section.startsWith(`${flow}#`) },
];

let spec: RelationSpec;
beforeAll(async () => {
  spec = await relationFixture();
});

const shownOf = (): RelationShown => {
  const shown = relationPage("protocol", entry, overviewRelations, relationTexts, spec).relation;
  if (!shown) throw new Error("the fixture makes no relation's page");
  return shown;
};

describe("splitRelation", () => {
  it("gives each page the parts of the sections of the documents it shows, and the purpose to the relation's page", () => {
    // WHEN
    const result = splitRelation(shownOf(), relationTexts, pages, sections, where);

    // THEN
    expect(result.errors).toEqual([]);
    const top = result.pages.get("protocol")?.parts;
    const child = result.pages.get("protocol/flow")?.parts;
    expect(top?.purpose).toBe("言葉");
    expect(top?.why?.heading).toBe("なぜ");
    expect(top?.journey?.layers.id).toBe(`${x}#層`);
    expect(top?.inside?.flow).toBeUndefined();
    expect(top?.inside?.frame?.heading).toBe("フレームの形");
    expect(top?.details?.sections.map((section) => section.id)).toEqual([`${x}#型`]);
    expect(top?.details?.notes?.id).toBe(`${x}#概要`);
    expect(result.pages.get("protocol")?.classes?.diagrams.map((diagram) => diagram.id)).toEqual([
      `${reference}#エラー`,
    ]);
    expect(child?.purpose).toBeUndefined();
    expect(child?.why).toBeUndefined();
    expect(child?.journey).toBeUndefined();
    expect(child?.inside?.heading).toBe("中");
    expect(child?.inside?.flow?.heading).toBe("主な流れ");
    expect(child?.inside?.frame).toBeUndefined();
    expect(child?.details?.sections.map((section) => section.id)).toEqual([`${flow}#SQL`, `${flow}#規則`]);
    expect(child?.details?.notes).toBeUndefined();
    expect(result.pages.get("protocol/flow")?.classes).toBeUndefined();
  });

  it("gives each page the anchors of the sections of the documents it shows", () => {
    // WHEN
    const result = splitRelation(shownOf(), relationTexts, pages, sections, where);

    // THEN
    const documents = (id: string) =>
      Object.keys(result.pages.get(id)?.parts.anchors ?? {}).map((key) => key.split("#")[0]);
    expect(new Set(documents("protocol"))).toEqual(new Set([x]));
    expect(new Set(documents("protocol/flow"))).toEqual(new Set([flow]));
  });

  it("names the drawings and the texts of the sections the parts show as written, and of a step only those from its table on", () => {
    // WHEN
    const result = splitRelation(shownOf(), relationTexts, pages, sections, where);

    // THEN
    const top = result.pages.get("protocol");
    const child = result.pages.get("protocol/flow");
    expect(top?.drawn).toEqual(
      expect.arrayContaining([
        [`${x}#層`, "flowchart"],
        [`${x}#フレーム`, "table"],
        [`${x}#1`, "table"],
        [`${x}#型`, "classDiagram"],
        [`${reference}#エラー`, "classDiagram"],
      ]),
    );
    expect(top?.texts).toEqual(expect.arrayContaining(["速い", "層の説明", "TCP", "型の説明"]));
    expect(top?.texts).not.toContain("a");
    expect(child?.drawn).toEqual(
      expect.arrayContaining([
        [`${flow}#全体像`, "sequenceDiagram"],
        [`${flow}#SQL`, "sequenceDiagram"],
        [`${flow}#2. 実行`, "table"],
      ]),
    );
    expect(child?.texts).toEqual(expect.arrayContaining(["流れ", "圧縮なし", "規則の説明"]));
    expect(child?.texts).not.toContain("送る");
    expect(child?.texts).not.toContain("つなぐ");
  });

  it("lists a part whose document no page shows", () => {
    // GIVEN: input(RelationPageScope[])
    const only: RelationPageScope[] = [{ id: "protocol", owns: (section) => !section.startsWith(`${flow}#`) }];

    // WHEN
    const result = splitRelation(shownOf(), relationTexts, only, sections, where);

    // THEN
    expect(result.errors).toEqual([
      `${where} inside flow: no page shows ${flow}#全体像`,
      `${where} details sections: no page shows ${flow}#SQL`,
      `${where} details sections: no page shows ${flow}#規則`,
    ]);
  });

  it("gives a page of sections the parts of its sections, and the document's other parts to the page that shows them", () => {
    // GIVEN: input(RelationPageScope[])
    const bySection: RelationPageScope[] = [
      { id: "protocol", owns: (section) => section !== `${flow}#規則` },
      { id: "protocol/rules", owns: (section) => section === `${flow}#規則` },
    ];

    // WHEN
    const result = splitRelation(shownOf(), relationTexts, bySection, sections, where);

    // THEN
    expect(result.errors).toEqual([]);
    const sectionsOf = (id: string) => result.pages.get(id)?.parts.details?.sections.map((section) => section.id);
    expect(sectionsOf("protocol")).toEqual([`${flow}#SQL`, `${x}#型`]);
    expect(sectionsOf("protocol/rules")).toEqual([`${flow}#規則`]);
  });

  it("gives a classDiagram of the specification to the page that takes it", () => {
    // GIVEN: input(RelationPageScope[])
    const taking: RelationPageScope[] = [
      ...pages,
      { id: "protocol/fields", owns: () => false, drawings: [`${reference}#エラー`] },
    ];

    // WHEN
    const result = splitRelation(shownOf(), relationTexts, taking, sections, where);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.pages.get("protocol")?.classes).toBeUndefined();
    expect(result.pages.get("protocol/fields")?.classes?.diagrams.map((diagram) => diagram.id)).toEqual([
      `${reference}#エラー`,
    ]);
    expect(result.pages.get("protocol/fields")?.drawn).toEqual([[`${reference}#エラー`, "classDiagram"]]);
  });
});

describe("withPlacedClasses", () => {
  const diagram = (id: string) => ({ id, title: id, source: "classDiagram" });
  const classes = { heading: "構造", hint: "そのまま", diagrams: [diagram("a.md#A"), diagram("a.md#B")] };

  it("takes the placed classDiagrams out of the classes, keeping the classes with the diagrams left and the details", () => {
    // GIVEN
    const shown: RelationShown = { parts: { anchors: {}, details: { heading: "詳細", sections: [] } }, classes };

    // WHEN
    const result = withPlacedClasses(shown, new Set(["a.md#A"]));

    // THEN
    expect(result).toEqual({
      ...shown,
      classes: { ...classes, diagrams: [diagram("a.md#B")] },
      placed: [diagram("a.md#A")],
    });
  });

  it("leaves out the classes and the details when no diagram nor section is left in them", () => {
    // GIVEN
    const shown: RelationShown = {
      parts: { anchors: { "a.md#A": "spec-a" }, details: { heading: "詳細", sections: [] } },
      classes,
      drawn: [["a.md#A", "classDiagram"]],
    };

    // WHEN
    const result = withPlacedClasses(shown, new Set(["a.md#A", "a.md#B"]));

    // THEN
    expect(result).toEqual({
      parts: { anchors: { "a.md#A": "spec-a" } },
      drawn: [["a.md#A", "classDiagram"]],
      placed: classes.diagrams,
    });
  });

  it("keeps the details with sections left in them when no diagram is left", () => {
    // GIVEN
    const split = splitRelation(shownOf(), relationTexts, pages, sections, where).pages.get("protocol");
    if (!split) throw new Error("the fixture gives the relation's page no parts");

    // WHEN
    const result = withPlacedClasses(split, new Set([`${reference}#エラー`]));

    // THEN
    expect(result.parts).toEqual(split.parts);
    expect(result.classes).toBeUndefined();
    expect(result.placed?.map((one) => one.id)).toEqual([`${reference}#エラー`]);
  });

  it("returns the page's parts as they are when it places none of their classDiagrams", () => {
    // GIVEN
    const shown: RelationShown = { parts: { anchors: {}, details: { heading: "詳細", sections: [] } }, classes };

    // WHEN
    const result = withPlacedClasses(shown, new Set(["m/c.md"]));

    // THEN
    expect(result).toBe(shown);
  });
});

describe("relationPlaces", () => {
  it("returns the anchors of the sections shown under headings of their own, in the order of the page", () => {
    // GIVEN: input(ShownParts)
    const { parts } = splitRelation(shownOf(), relationTexts, pages, sections, where).pages.get("protocol") ?? {
      parts: { anchors: {} },
    };

    // WHEN
    const result = relationPlaces(parts);

    // THEN
    expect(result).toEqual(["spec-x-層", "spec-x-フレーム", "spec-x-型", "spec-x-概要"]);
  });
});
