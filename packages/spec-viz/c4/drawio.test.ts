import { describe, expect, it } from "vite-plus/test";
import { type DrawioDiagram, drawioTabs, readDrawio } from "./drawio.ts";

const file = (cells: string) => `<mxfile>
  <diagram name="全体像" id="likec4-index"><mxGraphModel><root>
    <mxCell id="0"/>
    <mxCell id="1" parent="0" vertex="1" style="fillColor=none;"><mxGeometry width="800" height="600" as="geometry"/></mxCell>
    ${cells}
  </root></mxGraphModel></diagram>
  <diagram name="別のタブ" id="likec4-other"><mxGraphModel><root><mxCell id="0"/></root></mxGraphModel></diagram>
</mxfile>`;

const system = `<mxCell id="3" parent="1" vertex="1" style="container=1;" value="">
  <mxGeometry x="100" y="-50" width="400" height="300" as="geometry"/>
</mxCell>
<mxCell id="30" parent="3" vertex="1" style="shape=text;html=1;" value="サーバー">
  <mxGeometry x="8" y="8" width="60" height="18" as="geometry"/>
</mxCell>`;
const element = `<mxCell id="4" parent="3" vertex="1" style="html=1;likec4NavigateTo=connection;"
  value="&lt;div&gt;&lt;b style=&quot;font-size:19px;&quot;&gt;コネクション &amp;amp; ハンドラー&lt;/b&gt;&lt;br/&gt;&lt;span&gt;説明&lt;/span&gt;&lt;/div&gt;">
  <mxGeometry x="20" y="40" width="180" height="100" as="geometry"/>
</mxCell>`;
const client = `<mxCell id="2" parent="1" vertex="1" style="shape=actor;" value="&lt;b&gt;クライアント&lt;/b&gt;">
  <mxGeometry x="120" y="-300" width="240" height="135" as="geometry"/>
</mxCell>`;

describe("readDrawio", () => {
  it("reads the boxes of the tab chosen by name, with absolute coordinates through their parents and titles (the bold part, or the text cell inside)", () => {
    // GIVEN: input(string)
    const xml: string = file(system + element + client);

    // GIVEN: output(DrawioDiagram)
    const expected: DrawioDiagram = {
      vertices: [
        { cellId: "3", title: "サーバー", box: { x: 100, y: -50, width: 400, height: 300 } },
        {
          cellId: "4",
          title: "コネクション & ハンドラー",
          navigateTo: "connection",
          box: { x: 120, y: -10, width: 180, height: 100 },
        },
        { cellId: "2", title: "クライアント", box: { x: 120, y: -300, width: 240, height: 135 } },
      ],
      edges: [],
      unknown: [],
    };

    // WHEN
    const result = readDrawio(xml, "全体像");

    // THEN
    expect(result).toEqual(expected);
  });

  it("reads a line's end cells, label, whether it is orthogonal, exit and entry, and bend points with the parents' coordinates added", () => {
    // GIVEN: input(string)
    const xml: string = file(
      system +
        element +
        client +
        `<mxCell id="9" edge="1" parent="3" source="4" target="2" value="KILL"
          style="edgeStyle=orthogonalEdgeStyle;exitX=0;exitY=0.5;exitDx=0;exitDy=2;entryX=0.5;entryY=1;">
          <mxGeometry relative="1" as="geometry"><Array as="points"><mxPoint x="-20" y="90"/><mxPoint y="5"/></Array></mxGeometry>
        </mxCell>
        <mxCell id="10" edge="1" parent="1" source="2" target="4" value="SQL">
          <mxGeometry relative="1" as="geometry"/>
        </mxCell>`,
    );

    // WHEN
    const result = readDrawio(xml, "全体像");

    // THEN
    expect(result.edges).toEqual([
      {
        cellId: "9",
        source: "4",
        target: "2",
        label: "KILL",
        orthogonal: true,
        exit: { x: 0, y: 0.5, dx: 0, dy: 2 },
        entry: { x: 0.5, y: 1, dx: 0, dy: 0 },
        waypoints: [
          { x: 80, y: 40 },
          { x: 100, y: -45 },
        ],
      },
      { cellId: "10", source: "2", target: "4", label: "SQL", orthogonal: false, waypoints: [] },
    ]);
  });

  it("returns text cells outside any box and lines without both ends as cells that cannot be matched", () => {
    // GIVEN: input(string)
    const xml: string = file(
      system +
        `<mxCell id="20" parent="1" vertex="1" style="shape=text;" value="メモ"><mxGeometry as="geometry"/></mxCell>
        <mxCell id="21" edge="1" parent="1" source="3" value="宙に浮いた線"><mxGeometry relative="1" as="geometry"/></mxCell>`,
    );

    // WHEN
    const result = readDrawio(xml, "全体像");

    // THEN
    expect(result.unknown).toEqual(["text 20 'メモ' outside any box", "edge 21 without both ends"]);
  });

  it("throws when there is no tab of the name", () => {
    // GIVEN: input(string)
    const xml: string = file(system);

    // WHEN
    // THEN
    expect(() => readDrawio(xml, "ない")).toThrow("draw.io: no tab named ない");
  });
});

describe("drawioTabs", () => {
  it("returns the names of the tabs in order", () => {
    // GIVEN: input(string)
    const xml: string = file("");

    // WHEN
    // THEN
    expect(drawioTabs(xml)).toEqual(["全体像", "別のタブ"]);
  });
});
