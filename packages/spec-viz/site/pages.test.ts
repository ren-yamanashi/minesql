import { describe, expect, it } from "vite-plus/test";
import type { ModuleSpec, SpecData } from "../extract/types.ts";
import { sitePages } from "./pages.ts";

const module = (name: string, slug: string): ModuleSpec => ({
  entry: { name, description: "", dir: `0_${slug}` },
  slug,
  overviewId: slug,
  sources: [`0_${slug}/${slug}.md`],
  parts: [],
});
const spec: SpecData = {
  entries: [],
  overview: { direction: "TB", vertices: [], edges: [], subgraphs: [] },
  modules: [module("コネクションハンドラー", "connection"), module("未知のモジュール", "unknown")],
};

describe("sitePages", () => {
  it("puts the overview first, then a page for each module at its slug, in the module table's order", () => {
    expect(sitePages(spec)).toEqual([
      { path: "/", viewId: "index", title: "全体像", sources: ["README.md"] },
      {
        path: "/connection",
        viewId: "connection",
        title: "コネクションハンドラー",
        color: "#2f6bd8",
        sources: ["0_connection/connection.md"],
      },
      { path: "/unknown", viewId: "unknown", title: "未知のモジュール", sources: ["0_unknown/unknown.md"] },
    ]);
  });
});
