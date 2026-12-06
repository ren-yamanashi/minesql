import { describe, expect, it } from "vite-plus/test";
import {
  diagramHidden,
  diagramOf,
  diagramShown,
  opener,
  relationLine,
  type ScreenRect,
  shownDiagram,
  type XYFlow,
} from "./diagrams.ts";

interface FakeNode {
  id: string;
  navigateTo?: string;
  position: { x: number; y: number };
  measured: { width?: number; height?: number };
  width?: number;
  height?: number;
}

const fakeXYFlow = (nodes: FakeNode[], zoom: number, origin: { x: number; y: number }): XYFlow =>
  ({
    getNodes: () =>
      nodes.map((node) => ({ id: node.id, data: node.navigateTo ? { navigateTo: node.navigateTo } : {} })),
    getInternalNode: (id: string) => {
      const node = nodes.find((candidate) => candidate.id === id);
      return node && { ...node, internals: { positionAbsolute: node.position } };
    },
    getViewport: () => ({ x: origin.x, y: origin.y, zoom }),
    flowToScreenPosition: ({ x, y }: { x: number; y: number }) => ({ x: origin.x + x * zoom, y: origin.y + y * zoom }),
  }) as unknown as XYFlow;

describe("diagramOf", () => {
  it("returns a diagram waited for before it was drawn, once it is drawn", async () => {
    // GIVEN: input(XYFlow)
    const xyflow: XYFlow = fakeXYFlow([], 1, { x: 0, y: 0 });

    // WHEN
    const waited = diagramOf("waited");
    diagramShown("waited", xyflow);

    // THEN
    await expect(waited).resolves.toBe(xyflow);
    expect(shownDiagram("waited")).toBe(xyflow);
  });

  it("keeps the current diagram when another diagram of the same view is hidden", () => {
    const previous = fakeXYFlow([], 1, { x: 0, y: 0 });
    diagramShown("kept", previous);

    // GIVEN: input(XYFlow)
    const xyflow: XYFlow = fakeXYFlow([], 1, { x: 0, y: 0 });

    // WHEN
    diagramShown("kept", xyflow);
    diagramHidden("kept", previous);

    // THEN
    expect(shownDiagram("kept")).toBe(xyflow);
  });

  it("does not return a hidden diagram", () => {
    const xyflow = fakeXYFlow([], 1, { x: 0, y: 0 });
    diagramShown("hidden", xyflow);

    // WHEN
    diagramHidden("hidden", xyflow);

    // THEN
    expect(shownDiagram("hidden")).toBeUndefined();
  });
});

describe("opener", () => {
  it("returns the on-screen rectangle of the element that opens a view, scaled by the diagram's zoom", () => {
    // GIVEN: input(XYFlow)
    const xyflow: XYFlow = fakeXYFlow(
      [
        { id: "client", position: { x: 0, y: 0 }, measured: { width: 180, height: 100 } },
        {
          id: "server.conn",
          navigateTo: "connection",
          position: { x: 100, y: 200 },
          measured: { width: 180, height: 100 },
        },
      ],
      0.5,
      { x: 10, y: 20 },
    );

    // GIVEN: output(ScreenRect)
    const expected: ScreenRect = { left: 60, top: 120, width: 90, height: 50 };

    // WHEN
    const result = opener(xyflow, "connection");

    // THEN
    expect(result).toEqual(expected);
  });

  it("uses the size in the layout for an element not measured yet", () => {
    // GIVEN: input(XYFlow)
    const xyflow: XYFlow = fakeXYFlow(
      [
        {
          id: "server.session",
          navigateTo: "session",
          position: { x: 0, y: 0 },
          measured: {},
          width: 300,
          height: 600,
        },
      ],
      0.5,
      { x: 0, y: 0 },
    );

    // WHEN
    const result = opener(xyflow, "session");

    // THEN
    expect(result).toEqual({ left: 0, top: 0, width: 150, height: 300 });
  });

  it("returns undefined when no element opens the view", () => {
    // GIVEN: input(XYFlow)
    const xyflow: XYFlow = fakeXYFlow([{ id: "client", position: { x: 0, y: 0 }, measured: {} }], 1, { x: 0, y: 0 });

    // WHEN
    // THEN
    expect(opener(xyflow, "connection")).toBeUndefined();
  });
});

describe("relationLine", () => {
  const edges = [
    {
      source: "client",
      target: "server.conn",
      data: {
        points: [
          [100, 50],
          [110, 250],
        ],
        labelBBox: { x: 40, y: 140, width: 120, height: 20 },
      },
    },
    { source: "server.conn", target: "server.dispatcher", data: { points: [[0, 0]], labelBBox: null } },
  ];
  const fakeEdges = (zoom: number, origin: { x: number; y: number }): XYFlow =>
    ({
      getEdges: () => edges,
      flowToScreenPosition: ({ x, y }: { x: number; y: number }) => ({
        x: origin.x + x * zoom,
        y: origin.y + y * zoom,
      }),
    }) as unknown as XYFlow;

  it("returns the on-screen rectangle around the points and label of the line between two elements, in either direction", () => {
    // GIVEN: input(XYFlow)
    const xyflow: XYFlow = fakeEdges(0.5, { x: 10, y: 20 });

    // GIVEN: output(ScreenRect)
    const expected: ScreenRect = { left: 30, top: 45, width: 60, height: 100 };

    // WHEN
    const result = relationLine(xyflow, ["server.conn", "client"]);

    // THEN
    expect(result).toEqual(expected);
  });

  it("returns undefined when there is no line between the two elements", () => {
    // WHEN
    // THEN
    expect(relationLine(fakeEdges(1, { x: 0, y: 0 }), ["client", "server.dispatcher"])).toBeUndefined();
  });
});
