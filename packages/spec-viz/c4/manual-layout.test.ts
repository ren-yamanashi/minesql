import type { LayoutedView } from "likec4/core/types";
import { describe, expect, it } from "vite-plus/test";
import type { DrawioDiagram } from "./drawio.ts";
import { manualLayout, tabLayouts } from "./manual-layout.ts";

const label = { x: 0, y: 0, width: 40, height: 20 };
const view = {
  _type: "element",
  _stage: "layouted",
  _layout: "auto",
  id: "index",
  title: "全体像",
  autoLayout: { direction: "TB" },
  hash: "hash",
  bounds: { x: 0, y: 0, width: 10, height: 10 },
  drifts: ["nodes-added"],
  nodes: [
    {
      id: "a",
      title: "A",
      navigateTo: "a-view",
      x: 0,
      y: 0,
      width: 10,
      height: 10,
      labelBBox: label,
      drifts: ["added"],
    },
    { id: "b", title: "B", navigateTo: null, x: 0, y: 20, width: 10, height: 10, labelBBox: label },
  ],
  edges: [{ id: "e1", source: "a", target: "b", label: "読む", labelBBox: label, points: [[0, 0]], drifts: ["added"] }],
} as unknown as LayoutedView;

const drawing: DrawioDiagram = {
  vertices: [
    { cellId: "10", title: "A の箱", navigateTo: "a-view", box: { x: 100, y: 100, width: 180, height: 100 } },
    { cellId: "11", title: "B", box: { x: 100, y: 300, width: 180, height: 100 } },
  ],
  edges: [
    {
      cellId: "12",
      source: "10",
      target: "11",
      label: "読む",
      orthogonal: false,
      exit: { x: 0.5, y: 1, dx: 0, dy: 0 },
      entry: { x: 0.5, y: 0, dx: 0, dy: 0 },
      waypoints: [],
    },
  ],
  unknown: [],
};

describe("manualLayout", () => {
  it("箱を開くビューか題名で要素に、線を両端とラベルで関係に対応づけ、draw.io の座標を左上の余白 8px に寄せて移す", () => {
    // WHEN
    const result = manualLayout(view, drawing);

    // THEN
    expect(result.nodes.map(({ id, x, y, width, height }) => ({ id, x, y, width, height }))).toEqual([
      { id: "a", x: 8, y: 8, width: 180, height: 100 },
      { id: "b", x: 8, y: 208, width: 180, height: 100 },
    ]);
    expect(result.edges[0]).toMatchObject({
      controlPoints: [
        { x: 98, y: 120 },
        { x: 98, y: 196 },
      ],
      points: [
        [98, 108],
        [98, 112],
        [98, 116],
        [98, 120],
        [98, 145],
        [98, 171],
        [98, 196],
        [98, 200],
        [98, 204],
        [98, 208],
      ],
      labelBBox: { x: 78, y: 148, width: 40, height: 20 },
    });
    expect(result.bounds).toEqual({ x: 0, y: 0, width: 196, height: 316 });
  });

  it("LikeC4 が手で直した配置との違いとして付けた印を、作る配置に持ち込まない", () => {
    // WHEN
    const result = manualLayout(view, drawing);

    // THEN
    expect("drifts" in result).toBe(false);
    expect("_layout" in result).toBe(false);
    expect(result.nodes.some((node) => "drifts" in node)).toBe(false);
    expect(result.edges.some((edge) => "drifts" in edge)).toBe(false);
  });

  it("対応しない箱と線、箱のない要素、線のない関係、読めないセルを並べて例外を投げる", () => {
    // GIVEN: input(DrawioDiagram)
    const changed: DrawioDiagram = {
      vertices: [
        { cellId: "10", title: "A の箱", navigateTo: "a-view", box: { x: 0, y: 0, width: 180, height: 100 } },
        { cellId: "13", title: "C", box: { x: 0, y: 200, width: 180, height: 100 } },
      ],
      edges: [{ ...(drawing.edges[0] as DrawioDiagram["edges"][number]), target: "13", label: "書く" }],
      unknown: ["text 20 'メモ' outside any box"],
    };

    // WHEN
    // THEN
    expect(() => manualLayout(view, changed)).toThrow(
      [
        "the draw.io drawing does not match the view index:",
        "  text 20 'メモ' outside any box",
        "  box 13 'C' matches 0 elements",
        "  element b 'B' has no box",
        "  line 12 a -> 13 '書く' matches 0 relations",
        "  relation a -> b '読む' has no line",
      ].join("\n"),
    );
  });

  it("同じ 2 要素の間にラベルの違う関係が 2 本あれば、線をラベルの同じ関係に対応づける", () => {
    // GIVEN: input(LayoutedView)
    const edge = view.edges[0] as LayoutedView["edges"][number];
    const twoRelations = {
      ...view,
      edges: [
        { ...edge, id: "e1", label: "定義の参照" },
        { ...edge, id: "e2", label: "DDL" },
      ],
    } as unknown as LayoutedView;
    // GIVEN: input(DrawioDiagram)
    const line = drawing.edges[0] as DrawioDiagram["edges"][number];
    const twoLines: DrawioDiagram = {
      ...drawing,
      edges: [
        { ...line, cellId: "12", label: "DDL", exit: undefined, entry: undefined, waypoints: [{ x: 60, y: 250 }] },
        {
          ...line,
          cellId: "13",
          label: "定義の参照",
          exit: undefined,
          entry: undefined,
          waypoints: [{ x: 300, y: 250 }],
        },
      ],
    };

    // WHEN
    const result = manualLayout(twoRelations, twoLines);

    // THEN
    const a = result.nodes[0] as LayoutedView["nodes"][number];
    const at = (x: number, y: number) => ({ x: x - 100 + a.x, y: y - 100 + a.y });
    expect(result.edges.map(({ id, controlPoints }) => ({ id, controlPoints }))).toEqual([
      { id: "e1", controlPoints: [at(300, 250)] },
      { id: "e2", controlPoints: [at(60, 250)] },
    ]);
  });

  it("2 つの箱が同じ要素に対応すれば例外を投げる", () => {
    // GIVEN: input(DrawioDiagram)
    const doubled: DrawioDiagram = {
      ...drawing,
      vertices: [...drawing.vertices, { cellId: "15", title: "B", box: { x: 400, y: 300, width: 180, height: 100 } }],
    };

    // WHEN
    // THEN
    expect(() => manualLayout(view, doubled)).toThrow("box 15 'B' matches the element b another box matches");
  });

  it("2 本の線が同じ関係に対応すれば例外を投げる", () => {
    // GIVEN: input(DrawioDiagram)
    const doubled: DrawioDiagram = {
      ...drawing,
      edges: [...drawing.edges, { ...(drawing.edges[0] as DrawioDiagram["edges"][number]), cellId: "14" }],
    };

    // WHEN
    // THEN
    expect(() => manualLayout(view, doubled)).toThrow("line 14 a -> b '読む' matches a relation another line matches");
  });
});

describe("tabLayouts", () => {
  const box = (id: string, title: string, y: number) =>
    `<mxCell id="${id}" parent="1" vertex="1" value="${title}"><mxGeometry x="100" y="${y}" width="180" height="100" as="geometry"/></mxCell>`;
  const line = (target: string) =>
    `<mxCell id="12" parent="1" edge="1" source="10" target="${target}" value="読む"><mxGeometry as="geometry"/></mxCell>`;
  const tab = (name: string, cells: string) =>
    `<diagram name="${name}" id="${name}"><mxGraphModel><root><mxCell id="0"/><mxCell id="1" parent="0"/>${cells}</root></mxGraphModel></diagram>`;
  const views = [
    { ...view, id: "m", title: "読み書き", nodes: view.nodes.map((node) => ({ ...node, navigateTo: null })) },
    { ...view, id: "m_2", title: "起動", nodes: view.nodes.map((node) => ({ ...node, navigateTo: null })) },
  ] as unknown as LayoutedView[];
  const good = (name: string) => tab(name, box("10", "A", 100) + box("11", "B", 300) + line("11"));

  it("タブごとに、タブの名前を題名に持つビューの配置を作り、名前を挙げればそのタブだけを読む", () => {
    // GIVEN: input(string)
    const xml: string = `<mxfile>${good("読み書き")}${good("起動")}</mxfile>`;

    // WHEN
    // THEN
    expect(tabLayouts(views, xml).map((layout) => layout.id)).toEqual(["m", "m_2"]);
    expect(tabLayouts(views, xml, ["起動"]).map((layout) => layout.id)).toEqual(["m_2"]);
  });

  it("どのビューの題名でもないタブ、ないタブの名前、対応しない箱と線を、すべて挙げて例外を投げる", () => {
    // GIVEN: input(string)
    const xml: string = `<mxfile>${good("読み書き")}${tab("起動", box("10", "A", 100) + box("11", "C", 300) + line("11"))}${good("ほか")}</mxfile>`;

    // GIVEN: output(string[])
    const expected: string[] = [
      "no tab named 終わり",
      "the draw.io drawing does not match the view m_2:",
      "  box 11 'C' matches 0 elements",
      "  element b 'B' has no box",
      "  line 12 a -> 11 '読む' matches 0 relations",
      "  relation a -> b '読む' has no line",
      "the tab ほか matches 0 views",
    ];

    // WHEN
    // THEN
    expect(() => tabLayouts(views, xml, ["起動", "ほか", "終わり"])).toThrow(expected.join("\n"));
  });

  it("題名が同じビューが 2 つ以上あるタブがあれば例外を投げる", () => {
    // GIVEN: input(LayoutedView[])
    const twins = [
      ...views,
      { ...view, id: "m_3", title: "起動", nodes: view.nodes.map((node) => ({ ...node, navigateTo: null })) },
    ] as unknown as LayoutedView[];

    // GIVEN: input(string)
    const xml: string = `<mxfile>${good("起動")}</mxfile>`;

    // WHEN
    // THEN
    expect(() => tabLayouts(twins, xml)).toThrow("the tab 起動 matches 2 views");
  });
});
