import type { RootContent } from "mdast";
import { beforeAll, describe, expect, it } from "vite-plus/test";
import type { ByteTable } from "../extract/byte-tables.ts";
import type { RelationSpec, ShownDocument } from "../extract/relation-spec.ts";
import { anchorOf, type BlockSource, bandOf, nodeBlocks, sectionBlocks } from "./relation-blocks.ts";
import { relationBlockSource, relationDocuments, relationFixture } from "./relation-fixture.test-helper.ts";
import type { PageSequence } from "./sequences.ts";

const x = "001_protocol/x.md";
const flow = "001_protocol/flow.md";

let spec: RelationSpec;
beforeAll(async () => {
  spec = await relationFixture();
});

const documentOf = (source: BlockSource, document: string): ShownDocument => {
  const found = source.documents.get(document);
  if (!found) throw new Error(`no document ${document}`);
  return found;
};
const ownOf = (source: BlockSource, id: string): RootContent[] => source.sections.get(id)?.own ?? [];
const sequence: PageSequence = {
  id: `${flow}#全体像`,
  title: "接続の一生",
  at: 0,
  participants: [],
  boxes: [],
  nodes: [],
};

describe("anchorOf", () => {
  it.each<[string, string]>([
    [`${flow}#規則`, "spec-flow-規則"],
    ["001_protocol/x.md#Frame `Header` Size!", "spec-x-frame-header-size"],
  ])("gives the section %s the element %s, named by its file and heading", (id, anchor) => {
    // WHEN
    const result = anchorOf(id);

    // THEN
    expect(result).toBe(anchor);
  });
});

describe("sectionBlocks", () => {
  it("returns the section's own blocks, then each subsection under a heading of the given depth, with the ids it shows", () => {
    // GIVEN
    const source = relationBlockSource(spec);

    // WHEN
    const result = sectionBlocks(`${x}#違い`, source, 2);

    // THEN
    expect(result.blocks.map((block) => block.kind)).toEqual([
      "markdown",
      "heading",
      "markdown",
      "heading",
      "markdown",
    ]);
    expect(result.blocks[1]).toEqual({
      kind: "heading",
      id: `${x}#解釈`,
      depth: 2,
      children: [{ type: "text", value: "解釈" }],
      anchor: "spec-x-解釈",
    });
    expect(result.shown).toEqual([`${x}#違い`, `${x}#解釈`, `${x}#通知`]);
  });

  it("puts the headings of the subsections of a subsection one level deeper", async () => {
    // GIVEN
    const deeper = (relationDocuments[x] ?? "").replace("### 解釈\n- a\n", "### 解釈\n- a\n#### 読み方\n- c\n");
    const source = relationBlockSource(await relationFixture({ ...relationDocuments, [x]: deeper }));

    // WHEN
    const result = sectionBlocks(`${x}#違い`, source);

    // THEN
    const headings = result.blocks.flatMap((block) => (block.kind === "heading" ? [[block.id, block.depth]] : []));
    expect(headings).toEqual([
      [`${x}#解釈`, 1],
      [`${x}#読み方`, 2],
      [`${x}#通知`, 1],
    ]);
    expect(result.shown).toEqual([`${x}#違い`, `${x}#解釈`, `${x}#読み方`, `${x}#通知`]);
  });

  it("leaves out the subsections shown elsewhere, with their blocks and ids", () => {
    // GIVEN
    const source = relationBlockSource(spec, { elsewhere: new Set([`${x}#解釈`]) });

    // WHEN
    const result = sectionBlocks(`${x}#違い`, source);

    // THEN
    expect(result.blocks.map((block) => block.kind)).toEqual(["markdown", "heading", "markdown"]);
    expect(result.shown).toEqual([`${x}#違い`, `${x}#通知`]);
  });

  it("returns no blocks and no ids for a section the specification does not have", () => {
    // GIVEN
    const source = relationBlockSource(spec);

    // WHEN
    const result = sectionBlocks(`${x}#ない`, source);

    // THEN
    expect(result).toEqual({ blocks: [], shown: [] });
  });
});

describe("nodeBlocks", () => {
  it("plays a sequence diagram on the stage of its id", () => {
    // GIVEN
    const source = relationBlockSource(spec, { sequences: new Map([[sequence.id, sequence]]) });
    const node = ownOf(source, `${flow}#全体像`).find((candidate) => candidate.type === "code");
    if (!node) throw new Error("no diagram");

    // WHEN
    const result = nodeBlocks(node, documentOf(source, flow), source);

    // THEN
    expect(result).toEqual([{ kind: "sequence", sequence }]);
  });

  it.each<[string, string, boolean]>([
    ["a sequence diagram without a stage", `${flow}#全体像`, false],
    ["a flowchart", `${x}#層`, false],
    ["a classDiagram", `${x}#型`, true],
  ])("draws %s by mermaid from its source", (_, id, classDiagram) => {
    // GIVEN
    const source = relationBlockSource(spec);
    const node = ownOf(source, id).find((candidate) => candidate.type === "code");
    if (node?.type !== "code") throw new Error("no diagram");

    // WHEN
    const result = nodeBlocks(node, documentOf(source, id.slice(0, id.indexOf("#"))), source);

    // THEN
    expect(result).toEqual([{ kind: "diagram", source: node.value, classDiagram }]);
  });

  it("draws a byte table as a band, and leaves any other table as Markdown", () => {
    // GIVEN
    const source = relationBlockSource(spec);
    const byteTable = ownOf(source, `${x}#フレーム`).find((candidate) => candidate.type === "table");
    const otherTable = ownOf(source, `${flow}#2. 実行`).find((candidate) => candidate.type === "table");
    if (!byteTable || !otherTable) throw new Error("no table");

    // WHEN
    const band = nodeBlocks(byteTable, documentOf(source, x), source);
    const markdown = nodeBlocks(otherTable, documentOf(source, flow), source);

    // THEN
    expect(band.map((block) => (block.kind === "band" ? block.table.fields.map((field) => field.name) : []))).toEqual([
      ["length", "type"],
    ]);
    expect(markdown.map((block) => block.kind)).toEqual(["markdown"]);
  });

  it("leaves out the positions of the nodes, links a heading of the document to its section, keeps a link to the web, and empties any other link", () => {
    // GIVEN
    const source = relationBlockSource(spec);
    const link = (url: string) => ({ type: "link" as const, url, children: [{ type: "text" as const, value: url }] });
    const node: RootContent = {
      type: "paragraph",
      children: [
        link("#規則"),
        link(`#${encodeURIComponent("規則")}`),
        link("https://example.com/proto"),
        link("./x.md"),
        link("#ない"),
      ],
      position: { start: { line: 1, column: 1 }, end: { line: 1, column: 10 } },
    };

    // WHEN
    const result = nodeBlocks(node, documentOf(source, flow), source);

    // THEN
    const [block] = result;
    const urls = block?.kind === "markdown" && block.node.type === "paragraph" ? block.node.children : [];
    expect(urls.map((child) => (child.type === "link" ? child.url : child.type))).toEqual([
      `section:${flow}#規則`,
      `section:${flow}#規則`,
      "https://example.com/proto",
      "",
      "",
    ]);
    expect(JSON.stringify(result)).not.toContain('"position"');
  });
});

describe("bandOf", () => {
  it("draws each field by its name without backticks, its size in bytes when it is a number, and its offset when it has one", () => {
    // GIVEN: input(ByteTable)
    const table: ByteTable = {
      id: `${x}#1`,
      title: "フレーム",
      fields: [
        { name: "`length`", offset: "0", size: "4", meaning: "長さ" },
        { name: "payload", size: "可変", meaning: "`type` で決まる中身" },
      ],
      below: `${x}#2`,
    };

    // WHEN
    const result = bandOf(table);

    // THEN
    expect(result).toStrictEqual({
      id: `${x}#1`,
      title: "フレーム",
      fields: [
        { name: "length", offset: "0", size: "4", bytes: 4, meaning: "長さ" },
        { name: "payload", size: "可変", meaning: "`type` で決まる中身" },
      ],
    });
  });
});
