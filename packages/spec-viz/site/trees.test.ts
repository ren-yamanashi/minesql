import { describe, expect, it } from "vite-plus/test";
import type { TreeTexts } from "../c4/texts-yaml-trees.ts";
import { coverageSections } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { pageTrees, treeDescriptions } from "./trees.ts";

const markdown = [
  "# M",
  "",
  "## 式",
  "",
  "- 式はツリーで、リーフノードがカラム参照",
  "  - 全件走査は先頭から読む",
  "",
  "## 種類",
  "",
  "- フィルタは条件に合う行だけを返す",
].join("\n");
const documents: DocumentLines[] = [
  { document: "m/z.md", title: "Z", offset: 0, sections: [] },
  { document: "m/a.md", title: "M", offset: 40, sections: coverageSections(markdown, "m/a.md").sections },
];
const tree = (id: string, from: string[], source: string, tags?: Record<string, string[]>): ModelDiagram => ({
  id,
  module: "m",
  from,
  kind: "tree",
  source,
  ...(tags ? { tags } : {}),
});
const source = 'flowchart TD\n  IT["イテレータ"] --> TS["全件走査"]\n  IT -.-> NO["持たない"]';

describe("pageTrees", () => {
  it("draws each tree at its first section, with its title, its tags and the items that describe its nodes", async () => {
    // GIVEN
    const models = [tree("m/t.md", ["m/a.md#種類", "m/a.md#式"], source, { TS: ["読む"] })];
    const texts: Record<string, TreeTexts> = {
      "m/t.md": { title: "イテレータの種類", described: { TS: ["全件走査は", "フィルタは"] } },
    };

    // WHEN
    const result = await pageTrees(models, texts, documents, "m");

    // THEN
    expect(result).toEqual([
      {
        id: "m/t.md",
        title: "イテレータの種類",
        at: 40 + 8,
        roots: [
          {
            id: "IT",
            lines: ["イテレータ"],
            tags: [],
            faded: false,
            description: [],
            children: [
              {
                id: "TS",
                lines: ["全件走査"],
                tags: ["読む"],
                faded: false,
                description: ["全件走査は先頭から読む", "フィルタは条件に合う行だけを返す"],
                children: [],
              },
              { id: "NO", lines: ["持たない"], tags: [], faded: true, description: [], children: [] },
            ],
          },
        ],
      },
    ]);
    expect(treeDescriptions(result[0]?.roots ?? [])).toEqual([
      "全件走査は先頭から読む",
      "フィルタは条件に合う行だけを返す",
    ]);
  });

  it("leaves out the models that are not trees", async () => {
    // GIVEN
    const models = [{ ...tree("m/f.md", ["m/a.md#式"], "flowchart TD\n  a --> b"), kind: "flowchart" as const }];

    // WHEN
    const result = await pageTrees(models, undefined, documents, "m");

    // THEN
    expect(result).toEqual([]);
  });

  it("throws, listing every mismatch of the texts, the sections and the flowchart", async () => {
    // GIVEN
    const models = [
      tree("m/t.md", ["m/a.md#種類"], source),
      tree("m/u.md", ["m/a.md#ない節"], source),
      tree("m/v.md", ["m/a.md#式"], "flowchart LR\n  a --> b"),
    ];
    const texts: Record<string, TreeTexts> = {
      "m/t.md": { title: "", described: { XX: ["フィルタは"], TS: ["ない項目"] } },
      "m/u.md": { title: "" },
      "m/w.md": { title: "" },
    };

    // WHEN
    const result = pageTrees(models, texts, documents, "m");

    // THEN
    await expect(result).rejects.toThrow(
      [
        "the trees cannot be drawn:",
        "m trees: m/w.md is not a tree of models/",
        "m trees m/t.md described: XX is not a node",
        "m trees m/t.md described TS: no one item starts with ない項目",
        "m trees m/u.md: m/a.md#ない節 is not a section of the module's documents",
        "m trees: no texts for m/v.md",
        "m trees m/v.md: a tree is drawn from the top down (flowchart TD)",
      ].join("\n"),
    );
  });
});
