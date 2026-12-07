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
  it("adds the second and later diagrams to the module's page, with their subheadings as titles and numbered views", () => {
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

  it("puts the overview first, then the page of each module in the order of the module table, at the path of its slug", () => {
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

  it("gives the purpose and separates the main flow from the other diagrams when the texts have both", () => {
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

  it("gives the diagrams in the order written and no purpose when the texts have neither", () => {
    // GIVEN: output(SitePage)
    const expected: SitePage = { ...page, flows };

    // WHEN
    const result = withPageTexts(page, { elements: {}, relations: {} }, flows);

    // THEN
    expect(result).toEqual(expected);
  });

  it("gives no flows when there is no diagram", () => {
    // WHEN
    const result = withPageTexts(page, undefined, []);

    // THEN
    expect(result).toEqual(page);
  });

  it("titles a further diagram with its view's own title in the texts, and keeps the subheading of one without", () => {
    // GIVEN: input(SitePage)
    const withMore: SitePage = {
      ...page,
      moreDiagrams: [
        { viewId: "connection_2", title: "認証" },
        { viewId: "connection_3", title: "切断" },
      ],
    };

    // WHEN
    const result = withPageTexts(
      withMore,
      { elements: {}, relations: {}, views: { connection_2: { title: "認証の構成要素" } } },
      [],
    );

    // THEN
    expect(result.moreDiagrams).toEqual([
      { viewId: "connection_2", title: "認証の構成要素" },
      { viewId: "connection_3", title: "切断" },
    ]);
  });
});
