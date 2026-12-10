import { beforeAll, describe, expect, it } from "vite-plus/test";
import type { RelationSpec } from "../extract/relation-spec.ts";
import type { SpecBlock } from "./relation-blocks.ts";
import { relationParts } from "./relation-content.ts";
import { relationFixture, relationTexts } from "./relation-fixture.test-helper.ts";
import type { RelationTexts } from "./relation-texts.ts";
import type { PageMessage, PageNode } from "./sequences.ts";

const x = "001_protocol/x.md";
const flow = "001_protocol/flow.md";
const where = "relations/protocol";

let spec: RelationSpec;
beforeAll(async () => {
  spec = await relationFixture();
});

const kinds = (blocks: SpecBlock[]) => blocks.map((block) => block.kind);
const messages = (nodes: PageNode[]): PageMessage[] =>
  nodes.flatMap((node) =>
    node.kind === "block"
      ? node.branches.flatMap((branch) => messages(branch.nodes))
      : node.kind === "message"
        ? [node]
        : [],
  );

describe("relationParts", () => {
  it("lays out the parts of the page from the YAML and the sections of the specification, returning no failures when nothing drifts", () => {
    // WHEN
    const result = relationParts(relationTexts, spec, "protocol");

    // THEN
    expect(result.errors).toEqual([]);
    const { why, journey, inside, details } = result.parts;
    expect(why.rows).toEqual([
      ["解釈", "手で読む", "種別で読む"],
      ["通知", "送れない", "送れる"],
    ]);
    expect(kinds(why.features)).toEqual(["markdown"]);
    expect(kinds(journey.layers.blocks)).toEqual(["markdown", "diagram"]);
    expect(kinds(inside.flow.intro)).toEqual(["markdown"]);
    expect(inside.flow.sequence?.title).toBe("接続の一生");
    expect(inside.flow.steps.map((step) => [step.heading, step.text, kinds(step.extra)])).toEqual([
      ["1. 接続", "つなぐ段階", []],
      ["2. 実行", "送る段階", ["markdown", "markdown"]],
    ]);
    expect(inside.frame.band?.fields.map((field) => field.name)).toEqual(["length", "type"]);
    expect(kinds(inside.frame.after)).toEqual(["markdown"]);
    expect(kinds(inside.frame.beside)).toEqual(["markdown"]);
    expect(details.sections.map((shown) => shown.heading)).toEqual(["SQL", "規則", "型"]);
    expect(details.notes.heading).toBe("補足");
  });

  it("lays out a main flow without next with no buttons and no failures", () => {
    // GIVEN: input(RelationTexts)
    const { next: _, ...flow } = relationTexts.inside.flow;
    const texts: RelationTexts = { ...relationTexts, inside: { ...relationTexts.inside, flow } };

    // WHEN
    const result = relationParts(texts, spec, "protocol");

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.parts.inside.flow.next).toBeUndefined();
    expect(result.parts.inside.flow.steps.map((step) => step.heading)).toEqual(["1. 接続", "2. 実行"]);
  });

  it("makes the message matching a message name open its section, and turns links to headings in the opened section into IDs of the sections", () => {
    // WHEN
    const result = relationParts(relationTexts, spec, "protocol");

    // THEN
    const [sql] = result.parts.details.sections;
    const sequence = sql?.blocks.find((block) => block.kind === "sequence");
    const opened = sequence?.kind === "sequence" ? messages(sequence.sequence.nodes) : [];
    expect(opened.map((message) => message.opens)).toEqual([undefined, `${flow}#行の値`]);
    expect(sql?.letters.map((letter) => letter.heading)).toEqual(["行の値"]);
    expect(JSON.stringify(sql?.letters[0]?.blocks)).toContain(`"url":"section:${flow}#規則"`);
    expect(result.parts.anchors[`${flow}#規則`]).toBe("spec-flow-規則");
  });

  it("takes the subheadings shown elsewhere out of the parent section's body, and makes the subheadings shown with the parent section headings of the body", () => {
    // WHEN
    const result = relationParts(relationTexts, spec, "protocol");

    // THEN
    const headings = [...result.parts.inside.frame.before, ...result.parts.inside.frame.after].flatMap((block) =>
      block.kind === "heading" ? [block.id] : [],
    );
    expect(headings).toEqual([]);
    expect(result.shown).toContain(`${x}#例`);
    expect(result.shown).toContain(`${x}#型`);
  });

  it.each<[string, (texts: RelationTexts) => RelationTexts, string]>([
    [
      "対比表に仕様書の小見出しの行がない",
      (texts) => ({
        ...texts,
        why: { ...texts.why, comparison: { ...texts.why.comparison, rows: { 解釈: ["a", "b"] } } },
      }),
      `${where} why comparison: no row for 通知`,
    ],
    [
      "対比表に仕様書にない小見出しの行がある",
      (texts) => ({
        ...texts,
        why: {
          ...texts.why,
          comparison: { ...texts.why.comparison, rows: { ...texts.why.comparison.rows, 速さ: ["a", "b"] } },
        },
      }),
      `${where} why comparison: 速さ is not a subsection of the specification`,
    ],
    [
      "段の説明に仕様書の小見出しの説明がない",
      (texts) => ({ ...texts, inside: { ...texts.inside, flow: { ...texts.inside.flow, steps: { "1. 接続": "a" } } } }),
      `${where} inside flow steps: no text for 2. 実行`,
    ],
    [
      "段の説明に仕様書にない小見出しがある",
      (texts) => ({
        ...texts,
        inside: {
          ...texts.inside,
          flow: { ...texts.inside.flow, steps: { ...texts.inside.flow.steps, "3. 終了": "a" } },
        },
      }),
      `${where} inside flow steps: 3. 終了 is not a subsection of the specification`,
    ],
    [
      "メッセージの名前に当たるメッセージがない",
      (texts) => ({
        ...texts,
        details: { ...texts.details, sections: [{ section: `${flow}#SQL`, messages: { Column: `${flow}#行の値` } }] },
      }),
      `${where} messages: no message of ${flow}#SQL is Column`,
    ],
    [
      "メッセージが開く節が仕様書にない",
      (texts) => ({
        ...texts,
        details: { ...texts.details, sections: [{ section: `${flow}#SQL`, messages: { Row: `${flow}#列の値` } }] },
      }),
      `${where} details sections 0 messages: ${flow}#列の値 is not a section of the specification`,
    ],
    [
      "ページが出さない節があり、出さない一覧にもない",
      (texts) => ({ ...texts, unshown: {} }),
      `${where}: the page does not show 001_protocol/README.md#仕様`,
    ],
    [
      "出さない一覧に、ページが出す節がある",
      (texts) => ({ ...texts, unshown: { ...texts.unshown, [`${flow}#規則`]: "a" } }),
      `${where} unshown: the page shows ${flow}#規則`,
    ],
    [
      "出さない一覧に、仕様書にない節がある",
      (texts) => ({ ...texts, unshown: { ...texts.unshown, [`${flow}#手順`]: "a" } }),
      `${where} unshown: ${flow}#手順 is not a section of the specification`,
    ],
  ])("%sとき、ずれを返す", (_, change, message) => {
    // GIVEN: input(RelationTexts)
    const texts = change(relationTexts);

    // WHEN
    const result = relationParts(texts, spec, "protocol");

    // THEN
    expect(result.errors).toContain(message);
  });

  it("returns a drift when no note on the stage begins with a step's subheading", () => {
    // GIVEN: input(RelationSpec)
    const input: RelationSpec = {
      ...spec,
      sequences: spec.sequences.map((sequence) => ({
        ...sequence,
        diagram: {
          ...sequence.diagram,
          nodes: sequence.diagram.nodes.map((node) =>
            node.kind === "note" && node.text.startsWith("2.") ? { ...node, text: "実行" } : node,
          ),
        },
      })),
    };

    // WHEN
    const result = relationParts(relationTexts, input, "protocol");

    // THEN
    expect(result.errors).toContain(`${where} inside flow steps: no note of the stage begins with 2. 実行`);
  });
});
