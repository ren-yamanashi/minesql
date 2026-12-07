import { beforeAll, describe, expect, it } from "vite-plus/test";
import type { RelationSpec } from "../extract/relation-spec.ts";
import { withRangeBlocks } from "./range-blocks.ts";
import type { PageRanges } from "./ranges.ts";
import { relationParts } from "./relation-content.ts";
import { relationDocuments, relationFixture, relationTexts } from "./relation-fixture.test-helper.ts";

const flow = "001_protocol/flow.md";
const x = "001_protocol/x.md";

let spec: RelationSpec;
beforeAll(async () => {
  const documents = { ...relationDocuments };
  documents[flow] = (documents[flow] ?? "").replace("- 規則の説明\n", "- 規則の説明\n### 補足\n- 補足の説明\n");
  spec = await relationFixture(documents);
});

const drawing = (id: string, from: string): PageRanges => ({
  id,
  title: "区間",
  at: 0,
  from: [from],
  axis: "値",
  length: 4,
  rows: [],
});

describe("withRangeBlocks", () => {
  it("puts a drawing right after the heading of the first section it is drawn from", () => {
    // GIVEN
    const { parts } = relationParts(relationTexts, spec, "protocol");
    const ranges = drawing("protocol/r.md", `${flow}#補足`);

    // WHEN
    const result = withRangeBlocks(parts, [ranges], "relations/protocol");

    // THEN
    expect(result.errors).toEqual([]);
    const blocks = result.parts.details.sections[1]?.blocks ?? [];
    const heading = blocks.findIndex((block) => block.kind === "heading" && block.id === `${flow}#補足`);
    expect(heading).toBeGreaterThan(-1);
    expect(blocks[heading + 1]).toEqual({ kind: "ranges", ranges });
  });

  it("lists a drawing whose section's heading the page does not show among the blocks", () => {
    // GIVEN
    const { parts } = relationParts(relationTexts, spec, "protocol");

    // WHEN
    const result = withRangeBlocks(parts, [drawing("protocol/r.md", `${x}#型`)], "relations/protocol");

    // THEN
    expect(result.errors).toEqual([`relations/protocol ranges protocol/r.md: the page shows no heading of ${x}#型`]);
  });

  it("leaves the parts as they are without drawings", () => {
    // GIVEN
    const { parts } = relationParts(relationTexts, spec, "protocol");

    // WHEN
    const result = withRangeBlocks(parts, [], "relations/protocol");

    // THEN
    expect(result).toEqual({ parts, errors: [] });
  });
});
