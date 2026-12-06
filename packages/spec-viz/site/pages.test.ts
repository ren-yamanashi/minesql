import { describe, expect, it } from "vite-plus/test";
import type { ModuleSpec, SpecData } from "../extract/types.ts";
import type { PageFlowGroup } from "./flows.ts";
import { type SitePage, sitePages, withPageTexts } from "./pages.ts";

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

describe("withPageTexts", () => {
  const page: SitePage = { path: "/connection", viewId: "connection", title: "コネクションハンドラー" };
  const flows: PageFlowGroup[] = [
    {
      flows: [
        { id: "c.md#処理の流れ", title: "", at: 5, source: "flowchart TD\n    A", vertices: [], arrows: [] },
        { id: "c.md#接続", title: "接続", at: 9, source: "flowchart TD\n    B", vertices: [], arrows: [] },
      ],
    },
  ];

  it("文言に伝えたいことと主な流れがあれば、伝えたいことを付け、主な流れを残りの図と分ける", () => {
    // WHEN
    const result = withPageTexts(
      page,
      {
        purpose: "旅の入口",
        elements: {},
        relations: {},
        mainFlow: { id: "c.md#処理の流れ", heading: "主な流れ", restHeading: "細部" },
      },
      flows,
    );

    // THEN
    expect(result.purpose).toBe("旅の入口");
    expect(result.mainFlow?.group.flows.map((flow) => flow.id)).toEqual(["c.md#処理の流れ"]);
    expect(result.flows?.flatMap((group) => group.flows.map((flow) => flow.id))).toEqual(["c.md#接続"]);
  });

  it("文言に伝えたいことも主な流れもなければ、図を書かれた順のまま付け、伝えたいことを付けない", () => {
    // GIVEN: output(SitePage)
    const expected: SitePage = { ...page, flows };

    // WHEN
    const result = withPageTexts(page, { elements: {}, relations: {} }, flows);

    // THEN
    expect(result).toEqual(expected);
  });

  it("図がなければ処理の流れを付けない", () => {
    // WHEN
    const result = withPageTexts(page, undefined, []);

    // THEN
    expect(result).toEqual(page);
  });
});
