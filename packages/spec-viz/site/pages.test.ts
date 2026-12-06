import { describe, expect, it } from "vite-plus/test";
import type { ModuleSpec, SpecData } from "../extract/types.ts";
import { type SitePage, sitePages } from "./pages.ts";

const module = (name: string, slug: string): ModuleSpec => ({
  entry: { name, description: "", dir: `0_${slug}` },
  slug,
  overviewId: slug,
  sources: [`0_${slug}/${slug}.md`],
  parts: [],
});

describe("sitePages", () => {
  it("2 つ目からの図を、小見出しの題名と番号付きのビューで、モジュールのページに付ける", () => {
    // GIVEN: input(SpecData)
    const spec: SpecData = {
      entries: [],
      overview: { direction: "TB", vertices: [], edges: [], subgraphs: [] },
      modules: [
        {
          ...module("ストレージエンジン", "storage"),
          moreFlowcharts: [
            { title: "起動・リカバリと DDL", flowchart: { direction: "TB", vertices: [], edges: [], subgraphs: [] } },
          ],
        },
      ],
    };

    // GIVEN: output(SitePage["moreDiagrams"])
    const expected: SitePage["moreDiagrams"] = [{ viewId: "storage_2", title: "起動・リカバリと DDL" }];

    // WHEN
    const result = sitePages(spec);

    // THEN
    expect(result[1]?.moreDiagrams).toEqual(expected);
  });

  it("全体像を先頭に、モジュールの表の順で各モジュールのページを slug の path に置く", () => {
    // GIVEN: input(SpecData)
    const spec: SpecData = {
      entries: [],
      overview: { direction: "TB", vertices: [], edges: [], subgraphs: [] },
      modules: [module("コネクションハンドラー", "connection"), module("未知のモジュール", "unknown")],
    };

    // GIVEN: output(SitePage[])
    const expected: SitePage[] = [
      { path: "/", viewId: "index", title: "全体像" },
      {
        path: "/connection",
        viewId: "connection",
        title: "コネクションハンドラー",
        color: "#2f6bd8",
      },
      { path: "/unknown", viewId: "unknown", title: "未知のモジュール" },
    ];

    // WHEN
    const result = sitePages(spec);

    // THEN
    expect(result).toEqual(expected);
  });
});
