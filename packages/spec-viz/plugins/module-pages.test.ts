import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { SitePage } from "../site/pages.ts";
import { assertCoverage, readModelDiagrams } from "./module-pages.ts";

const fence = (source: string) => ["```mermaid", source, "```"].join("\n");
const model = (source: string) => ["---", "from:", "  - m/a.md#流れ", "---", "", fence(source)].join("\n");
const modules = [{ slug: "conn" }] as ModuleSpec[];

describe("readModelDiagrams", () => {
  it("reads the classes of the class diagrams", async () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "models-"));
    mkdirSync(join(dir, "conn"));
    writeFileSync(join(dir, "conn", "c.md"), model("classDiagram\n  class A\n  class B"));

    // WHEN
    const result = await readModelDiagrams(dir, modules);

    // THEN
    expect(result.map(({ id, classes }) => [id, classes])).toEqual([["conn/c.md", ["A", "B"]]]);
  });

  it("throws for a model of no module's page", async () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "models-"));
    mkdirSync(join(dir, "other"));
    writeFileSync(join(dir, "other", "c.md"), model("graph LR\n  a --> b"));

    // WHEN
    // THEN
    await expect(readModelDiagrams(dir, modules, ["protocol"])).rejects.toThrow(
      "models/other/c.md: other is not the page of a module or a relation",
    );
  });

  it("reads a model of a relation's page", async () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "models-"));
    mkdirSync(join(dir, "protocol"));
    writeFileSync(join(dir, "protocol", "f.md"), model("graph LR\n  a --> b"));

    // WHEN
    const result = await readModelDiagrams(dir, modules, ["protocol"]);

    // THEN
    expect(result.map(({ id }) => id)).toEqual(["protocol/f.md"]);
  });
});

describe("assertCoverage", () => {
  it("throws for notes of a diagram the page does not draw, and for a section of a finished document no page shows", () => {
    // GIVEN
    const spec = new Map([["m/a.md", coverageSections("## 流れ\n\n- x\n\n## 規則\n\n- y\n", "m/a.md")]]);
    const page: SitePage = { path: "/m", viewId: "m", title: "M" };
    const texts = {
      m: {
        elements: {},
        relations: {},
        notes: { "m/a.md#流れ": ["x"] },
        coverage: { finished: ["m/a.md"], sections: { "m/a.md#流れ": { read: ["x"] } } },
      },
    };

    // WHEN
    // THEN
    expect(() => assertCoverage([page], texts, [], spec, () => true)).toThrow(
      "m notes: m/a.md#流れ is not drawn\ncoverage finished: m/a.md#規則 is not shown",
    );
  });

  it("throws for a part of support the page shows as written, and for support on a page whose module has no table of support", () => {
    // GIVEN
    const id = "m/a.md#構成";
    const spec = new Map([["m/a.md", coverageSections("## 構成\n\nc\n", "m/a.md")]]);
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      classes: [
        {
          id: "m/c.md",
          title: "",
          source: "",
          after: "m",
          classes: [{ name: "A", tone: { kind: "accent" }, description: ["c"] }],
        },
      ],
    };
    const coverage = { finished: [], sections: { [id]: { support: ["c"] } } };
    const texts = { m: { elements: {}, relations: {}, coverage } };

    // WHEN
    // THEN
    expect(() => assertCoverage([page], texts, [], spec, () => false)).toThrow(
      [
        `m coverage ${id} support: c is shown by class descriptions`,
        `m coverage ${id} support: the page's module has no table of support`,
      ].join("\n"),
    );
  });

  it("finishes a document on a page that shows sections of it when another page's coverage finishes it", () => {
    // GIVEN
    const spec = new Map([["m/a.md", coverageSections("## 流れ\n\n- x\n\n## 規則\n\n- y\n", "m/a.md")]]);
    const pages: SitePage[] = [
      { path: "/m", viewId: "m", title: "M" },
      { path: "/m/b", viewId: "m_b", title: "B", texts: "m/b", parent: "/m" },
    ];
    const texts = {
      m: {
        elements: {},
        relations: {},
        coverage: { finished: ["m/a.md"], sections: { "m/a.md#流れ": { read: ["x"] } } },
      },
      "m/b": { elements: {}, relations: {}, coverage: { finished: [], sections: { "m/a.md#規則": {} } } },
    };

    // WHEN
    // THEN
    expect(() => assertCoverage(pages, texts, [], spec, () => true)).toThrow(
      "m/b coverage m/a.md#規則: the item y is not shown",
    );
  });

  it("passes a page that leaves a part to the table of support and does not show it", () => {
    // GIVEN
    const markdown = `## 流れ\n\n- x\n- y\n\n${fence("flowchart TD\n  p --> q")}\n`;
    const spec = new Map([["m/a.md", coverageSections(markdown, "m/a.md")]]);
    const page: SitePage = { path: "/m", viewId: "m", title: "M" };
    const coverage = {
      finished: ["m/a.md"],
      sections: { "m/a.md#流れ": { drawn: ["m"], read: ["x"], support: ["y"] } },
    };
    const texts = { m: { elements: {}, relations: {}, coverage } };

    // WHEN
    const result = () => assertCoverage([page], texts, [], spec, () => true);

    // THEN
    expect(result).not.toThrow();
  });

  it("counts the parts the page shows as it writes them: trimmed and with the site's title words", () => {
    // GIVEN
    const markdown = `## 流れ\n\n- MySQL での仕様\n- 固定 (MySQL は可変)\n\n${fence("flowchart TD\n  p --> q")}\n`;
    const spec = new Map([["m/a.md", coverageSections(markdown, "m/a.md")]]);
    const notes = [
      { text: "MySQL の仕様", children: [] },
      { text: "固定", children: [] },
    ];
    const page: SitePage = { path: "/m", viewId: "m", title: "M", flows: [{ flows: [], notes: { m: notes } }] };
    const coverage = { finished: ["m/a.md"], sections: { "m/a.md#流れ": { drawn: ["m"], trim: ["固定"] } } };
    const texts = { m: { elements: {}, relations: {}, coverage } };

    // WHEN
    const result = () => assertCoverage([page], texts, [], spec, () => true);

    // THEN
    expect(result).not.toThrow();
  });

  it("counts the parts the notes below a further diagram of the module show as shown", () => {
    // GIVEN
    const markdown = `## 起動\n\nx の段落\n\n${fence("flowchart TD\n  p --> q")}\n`;
    const spec = new Map([["m/README.md", coverageSections(markdown, "m/README.md")]]);
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      moreDiagrams: [{ viewId: "m_2", title: "起動", notes: [{ text: "x の段落", children: [] }] }],
    };
    const coverage = { finished: ["m/README.md"], sections: { "m/README.md#起動": { drawn: ["m_2"] } } };
    const texts = { m: { elements: {}, relations: {}, notes: { m_2: ["x"] }, coverage } };

    // WHEN
    const result = () => assertCoverage([page], texts, [], spec, () => true);

    // THEN
    expect(result).not.toThrow();
  });

  it("counts the parts the page shows reworded, and throws for a text two sections trim or reword otherwise", () => {
    // GIVEN
    const markdown = `## 流れ\n\n- 既定は MySQL と同じ 8\n\n${fence("flowchart TD\n  p --> q")}\n\n## 規則\n\n- 既定は MySQL と同じ 8\n`;
    const spec = new Map([["m/a.md", coverageSections(markdown, "m/a.md")]]);
    const notes = [{ text: "既定は 8", children: [] }];
    const page: SitePage = { path: "/m", viewId: "m", title: "M", flows: [{ flows: [], notes: { m: notes } }] };
    const reword = (words: string) => ({ 既定は: [{ words }] });
    const texts = (rule: string) => ({
      m: {
        elements: {},
        relations: {},
        coverage: {
          finished: ["m/a.md"],
          sections: {
            "m/a.md#流れ": { drawn: ["m"], reword: reword("MySQL と同じ") },
            "m/a.md#規則": { by: ["m/a.md#流れ"], reword: reword(rule) },
          },
        },
      },
    });

    // WHEN
    const alike = () => assertCoverage([page], texts("MySQL と同じ"), [], spec, () => true);
    const otherwise = () => assertCoverage([page], texts("MySQL と同じ 8"), [], spec, () => true);

    // THEN
    expect(alike).not.toThrow();
    expect(otherwise).toThrow(
      "m coverage m/a.md#規則: 既定は MySQL と同じ 8 is trimmed or reworded otherwise in m coverage m/a.md#流れ",
    );
  });

  it("counts the parts the notes of a drawing another page takes show as shown by the page that names the section", () => {
    // GIVEN
    const spec = new Map([["m/a.md", coverageSections("## 流れ\n\n- x\n", "m/a.md")]]);
    const models = [{ id: "m/o.md", module: "m", from: ["m/a.md#流れ"], kind: "sequenceDiagram" as const, source: "" }];
    const sequence = { id: "m/o.md", title: "", at: 0, participants: [], boxes: [], nodes: [] };
    const notes = { "m/o.md": [{ text: "x", children: [] }] };
    const pages: SitePage[] = [
      { path: "/m", viewId: "m", title: "M" },
      {
        path: "/m/x",
        viewId: "m_x",
        title: "X",
        texts: "m/x",
        parent: "/m",
        flows: [{ flows: [], sequences: [sequence], notes }],
      },
    ];
    const texts = {
      m: {
        elements: {},
        relations: {},
        coverage: { finished: ["m/a.md"], sections: { "m/a.md#流れ": { models: ["m/o.md"] } } },
      },
      "m/x": { elements: {}, relations: {}, notes: { "m/o.md": ["x"] } },
    };
    const taken = new Map([["m/x", { "m/o.md": ["m/a.md#流れ"] }]]);

    // WHEN
    const without = () => assertCoverage(pages, texts, models, spec, () => true);
    const result = () => assertCoverage(pages, texts, models, spec, () => true, taken);

    // THEN
    expect(without).toThrow("m coverage m/a.md#流れ: the item x is not shown");
    expect(result).not.toThrow();
  });
});
