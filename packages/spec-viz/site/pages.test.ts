import { describe, expect, it } from "vite-plus/test";
import type { ModuleSpec, SpecData } from "../extract/types.ts";
import type { PageFlowGroup } from "./flows.ts";
import {
  ancestorPages,
  bytesPage,
  childPageLinks,
  childSitePages,
  moreDiagramSections,
  type SitePage,
  sitePages,
  withPageTexts,
} from "./pages.ts";

describe("ancestorPages", () => {
  it("returns the pages above a page from its module's page down, and none for a page without one above it", () => {
    // GIVEN
    const top: SitePage = { path: "/storage", viewId: "storage", title: "ストレージエンジン" };
    const part: SitePage = { path: "/storage/buffer", viewId: "b", title: "バッファ", parent: "/storage" };
    const spec: SitePage = { path: "/storage/buffer/r", viewId: "r", title: "詳細", parent: "/storage/buffer" };

    // WHEN
    const result = [ancestorPages([top, part, spec], spec), ancestorPages([top, part, spec], top)];

    // THEN
    expect(result).toEqual([[top, part], []]);
  });
});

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
      { path: "/", viewId: "index", title: "Overview" },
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

  it("puts the notes keyed by a further diagram's view below it, and none below one without notes", () => {
    // GIVEN: input(SitePage)
    const withMore: SitePage = {
      ...page,
      moreDiagrams: [
        { viewId: "connection_2", title: "認証" },
        { viewId: "connection_3", title: "切断" },
      ],
    };
    const notes = { connection_2: [{ text: "認証は接続ごとに行う", children: [] }] };

    // WHEN
    const result = withPageTexts(withMore, undefined, [], notes);

    // THEN
    expect(result.moreDiagrams).toEqual([
      { viewId: "connection_2", title: "認証", notes: notes.connection_2 },
      { viewId: "connection_3", title: "切断" },
    ]);
  });
});

describe("moreDiagramSections", () => {
  it("gives a further diagram of a document the 構成要素 section of it, and one of the storage engine's README the section under its title", () => {
    // GIVEN
    const flowchart = { direction: "TB", vertices: [], edges: [], subgraphs: [] } as const;
    const storage: ModuleSpec = {
      ...module("ストレージエンジン", "storage"),
      sources: ["011_storage/README.md"],
      moreFlowcharts: [
        { title: "起動・リカバリと DDL", flowchart: { ...flowchart, vertices: [], edges: [], subgraphs: [] } },
        {
          title: "バッファプール",
          flowchart: { ...flowchart, vertices: [], edges: [], subgraphs: [] },
          document: "011_storage/003_buffer/buffer_pool.md",
          part: "バッファプール",
        },
      ],
    };

    // WHEN
    const result = moreDiagramSections(storage);

    // THEN
    expect(result).toEqual({
      storage_2: ["011_storage/README.md#起動・リカバリと DDL"],
      storage_3: ["011_storage/003_buffer/buffer_pool.md#構成要素"],
    });
  });

  it("gives no section for a module without further diagrams", () => {
    // WHEN
    const result = moreDiagramSections(module("コネクションハンドラー", "connection"));

    // THEN
    expect(result).toEqual({});
  });
});

describe("sitePages with child pages", () => {
  it("follows a module's page with its child pages, moving the diagram of a child page's document to it", () => {
    // GIVEN: input(SpecData)
    const flowchart = { direction: "TB", vertices: [], edges: [], subgraphs: [] } as const;
    const spec: SpecData = {
      entries: [],
      overview: { ...flowchart, vertices: [], edges: [], subgraphs: [] },
      modules: [
        {
          ...module("コネクションハンドラー", "connection"),
          moreFlowcharts: [
            { title: "認証の構成要素", flowchart: { ...flowchart, vertices: [], edges: [], subgraphs: [] } },
          ],
        },
      ],
    };
    const child = {
      module: "connection",
      id: "connection/auth",
      path: "/connection/auth",
      parent: "connection",
      document: "0_connection/auth.md",
      title: "認証",
      after: "a.md#流れ",
      reference: false,
      view: "connection_2",
    };

    // WHEN
    const result = sitePages(spec, [child]);

    // THEN
    expect(result.slice(1)).toEqual([
      {
        path: "/connection",
        viewId: "connection",
        title: "コネクションハンドラー",
        color: expect.any(String),
        childLinks: [{ after: "a.md#流れ", path: "/connection/auth", title: "認証" }],
      },
      {
        path: "/connection/auth",
        viewId: "connection_2",
        title: "認証",
        texts: "connection/auth",
        parent: "/connection",
        color: expect.any(String),
      },
    ]);
  });

  it("puts a child page under the page above it, links a reference document's page at the end of that page, and gives a page without a view no diagram", () => {
    // GIVEN: input(SpecData)
    const spec: SpecData = {
      entries: [],
      overview: { direction: "TB", vertices: [], edges: [], subgraphs: [] },
      modules: [module("ストレージエンジン", "storage")],
    };
    const base = { module: "storage", title: "", reference: false };
    const children = [
      { ...base, id: "storage/buffer", path: "/storage/buffer", parent: "storage", document: "b.md", after: "x" },
      {
        ...base,
        id: "storage/buffer/reference/spec",
        path: "/storage/buffer/reference/spec",
        parent: "storage/buffer",
        document: "reference/b_spec.md",
        reference: true,
      },
    ];

    // WHEN
    const result = sitePages(spec, children);

    // THEN
    expect(
      result.slice(1).map(({ path, viewId, parent, withoutDiagram, childLinks, referenceLinks }) => ({
        path,
        viewId,
        parent,
        withoutDiagram,
        childLinks,
        referenceLinks,
      })),
    ).toEqual([
      {
        path: "/storage",
        viewId: "storage",
        parent: undefined,
        withoutDiagram: undefined,
        childLinks: [{ after: "x", path: "/storage/buffer", title: "" }],
        referenceLinks: undefined,
      },
      {
        path: "/storage/buffer",
        viewId: "storage/buffer",
        parent: "/storage",
        withoutDiagram: true,
        childLinks: undefined,
        referenceLinks: [{ path: "/storage/buffer/reference/spec", title: "" }],
      },
      {
        path: "/storage/buffer/reference/spec",
        viewId: "storage/buffer/reference/spec",
        parent: "/storage/buffer",
        withoutDiagram: true,
        childLinks: undefined,
        referenceLinks: undefined,
      },
    ]);
  });

  it("draws the view of an element on its page with a card no taller than it, a page of byte tables without a diagram, and no diagram of parts merged into the module's first one", () => {
    // GIVEN: input(SpecData)
    const flowchart = { direction: "TB", vertices: [], edges: [], subgraphs: [] } as const;
    const spec: SpecData = {
      entries: [],
      overview: { ...flowchart, vertices: [], edges: [], subgraphs: [] },
      modules: [
        {
          ...module("コネクションハンドラー", "connection"),
          moreFlowcharts: [
            {
              title: "認証の構成要素",
              flowchart: { ...flowchart, vertices: [], edges: [], subgraphs: [] },
              document: "0_connection/auth.md",
            },
          ],
        },
      ],
    };
    const base = { module: "connection", reference: false };
    const children = [
      {
        ...base,
        id: "connection/server",
        path: "/connection/server",
        parent: "connection",
        sections: ["0_connection/connection.md#サーバー"],
        element: "server.conn.s",
        title: "サーバー",
        view: "connection_server",
      },
      {
        ...base,
        id: "connection/server/bytes",
        path: "/connection/server/bytes",
        parent: "connection/server",
        tables: ["0_connection/connection.md#サーバー"],
        title: "並び",
        after: "x",
      },
    ];

    // WHEN
    const result = sitePages(spec, children);

    // THEN
    expect(result.slice(1)).toEqual([
      { path: "/connection", viewId: "connection", title: "コネクションハンドラー", color: expect.any(String) },
      {
        path: "/connection/server",
        viewId: "connection_server",
        title: "サーバー",
        texts: "connection/server",
        parent: "/connection",
        elementView: true,
        color: expect.any(String),
        childLinks: [{ after: "x", path: "/connection/server/bytes", title: "並び" }],
      },
      {
        path: "/connection/server/bytes",
        viewId: "connection/server/bytes",
        title: "並び",
        texts: "connection/server/bytes",
        parent: "/connection/server",
        withoutDiagram: true,
        bytes: true,
        color: expect.any(String),
      },
    ]);
  });

  it("puts the pages of the documents across the specification after the modules, without a diagram, with their child pages", () => {
    // GIVEN: input(SpecData)
    const spec: SpecData = {
      entries: [],
      overview: { direction: "TB", vertices: [], edges: [], subgraphs: [] },
      modules: [module("ACL", "acl")],
    };
    const errors = { ...module("エラーの一覧", "errors"), overviewId: "" };
    const child = {
      module: "errors",
      id: "errors/reference/spec",
      path: "/errors/reference/spec",
      parent: "errors",
      document: "errors/reference/spec.md",
      title: "参照資料",
      reference: true,
    };

    // GIVEN: output(SitePage[])
    const expected: SitePage[] = [
      {
        path: "/errors",
        viewId: "errors",
        title: "エラーの一覧",
        withoutDiagram: true,
        across: true,
        referenceLinks: [{ path: "/errors/reference/spec", title: "参照資料" }],
      },
      {
        path: "/errors/reference/spec",
        viewId: "errors/reference/spec",
        title: "参照資料",
        texts: "errors/reference/spec",
        parent: "/errors",
        withoutDiagram: true,
        across: true,
      },
    ];

    // WHEN
    const result = sitePages(spec, [child], [errors]);

    // THEN
    expect(result.map((page) => page.path)).toEqual(["/", "/acl", "/errors", "/errors/reference/spec"]);
    expect(result.slice(2)).toEqual(expected);
  });
});

describe("childPageLinks and childSitePages", () => {
  const base = { module: "protocol", reference: false };
  const children = [
    {
      ...base,
      id: "protocol/flow",
      path: "/protocol/flow",
      parent: "protocol",
      document: "f.md",
      title: "流れ",
      after: "a",
    },
    {
      ...base,
      id: "protocol/reference/spec",
      path: "/protocol/reference/spec",
      parent: "protocol",
      document: "reference/spec.md",
      title: "詳細",
      reference: true,
    },
  ];

  it("links a page to its child pages after their drawings, and to those of reference documents at its end", () => {
    // WHEN
    const result = childPageLinks(children, "protocol");

    // THEN
    expect(result).toEqual({
      childLinks: [{ after: "a", path: "/protocol/flow", title: "流れ" }],
      referenceLinks: [{ path: "/protocol/reference/spec", title: "詳細" }],
    });
  });

  it("makes the pages of child pages in the color given, under the page above each, without a diagram when they have no view", () => {
    // WHEN
    const result = childSitePages(children.slice(0, 1), children, "#AC4D39");

    // THEN
    expect(result).toEqual([
      {
        path: "/protocol/flow",
        viewId: "protocol/flow",
        title: "流れ",
        texts: "protocol/flow",
        parent: "/protocol",
        withoutDiagram: true,
        color: "#AC4D39",
      },
    ]);
  });

  it("draws the drawings of a page of drawings alone under the heading of byte layouts", () => {
    // GIVEN
    const drawn = {
      ...base,
      id: "protocol/fields",
      path: "/protocol/fields",
      parent: "protocol",
      title: "欄",
      after: "a",
    };

    // WHEN
    const result = childSitePages([{ ...drawn, drawings: ["m/f.md"] }], [], undefined);

    // THEN
    expect(result).toEqual([
      {
        path: "/protocol/fields",
        viewId: "protocol/fields",
        title: "欄",
        texts: "protocol/fields",
        parent: "/protocol",
        withoutDiagram: true,
        bytes: true,
      },
    ]);
  });
});

describe("bytesPage", () => {
  const base = {
    module: "storage",
    id: "storage/x",
    path: "/storage/x",
    parent: "storage",
    title: "x",
    reference: false,
  };

  it("tells a page of byte tables and a page of drawings alone from a page of a document or of sections", () => {
    // GIVEN
    const children = [
      { ...base, tables: ["b.md#ノード"], drawings: ["m/r.md"] },
      { ...base, drawings: ["m/r.md"] },
      { ...base, document: "b.md" },
      { ...base, sections: ["b.md#ノード"] },
    ];

    // WHEN
    const result = children.map(bytesPage);

    // THEN
    expect(result).toEqual([true, true, false, false]);
  });
});
