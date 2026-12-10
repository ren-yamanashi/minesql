import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { SitePage } from "../site/pages.ts";
import { withLeads } from "./page-leads.ts";

const tree = (id: string, title: string) => ({ id, title, at: 0, roots: [] });

const pages: SitePage[] = [
  {
    path: "/m",
    viewId: "m",
    title: "M",
    flows: [{ flows: [], trees: [tree("m/s.md", "流れ"), tree("m/u.md", "別の流れ")] }],
    childLinks: [{ after: "m/s.md", path: "/m/c", title: "C" }],
  },
  { path: "/m/c", viewId: "m/c", title: "C", texts: "m/c" },
  { path: "/n", viewId: "n", title: "N", flows: [{ flows: [], trees: [tree("n/t.md", "木")] }] },
];

const texts = (leadsTo: Record<string, string[]>): Record<string, PageTexts> => ({
  m: { elements: {}, relations: {}, leadsTo },
});

describe("withLeads", () => {
  it("gives a page the links of its texts after each drawing, in the order of the lists", () => {
    // WHEN
    const result = withLeads(pages, texts({ "m/s.md": ["n/t.md", "/n"], "m/u.md": ["/m/c"] }));

    // THEN
    expect(result[0]?.leads).toEqual([
      { after: "m/s.md", path: "/n", title: "N", to: { drawing: "n/t.md", title: "木" } },
      { after: "m/s.md", path: "/n", title: "N" },
      { after: "m/u.md", path: "/m/c", title: "C" },
    ]);
    expect(result.slice(1)).toEqual(pages.slice(1));
  });

  it("throws listing a drawing a link cannot stand after, a link that leads nowhere, and a link that leads where another after the drawing does", () => {
    // GIVEN
    const leadsTo = { "m/x.md": ["/n"], "m/s.md": ["/m/c", "/x", "n/t.md", "n/t.md trees"], "m/u.md": ["/n", "/n"] };

    // WHEN
    // THEN
    expect(() => withLeads(pages, texts(leadsTo))).toThrow(
      [
        "the texts do not match the pages:",
        "m leadsTo: m/x.md is not a drawing of the page's flows nor a class diagram of models/ the page draws",
        "m leadsTo m/s.md: /m/c leads where another link after the drawing leads",
        "m leadsTo m/s.md: /x is the path of no page",
        "m leadsTo m/s.md: n/t.md trees leads where another link after the drawing leads",
        "m leadsTo m/u.md: /n leads where another link after the drawing leads",
      ].join("\n"),
    );
  });
});
