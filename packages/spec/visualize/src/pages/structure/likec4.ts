import { LikeC4Styles } from "@likec4/core";
import { Builder } from "@likec4/core/builder";
import { computeParsedModelData } from "@likec4/core/compute-view";
import { LikeC4Model } from "@likec4/core/model";
import type { ComputedEdge, ComputedElementView, ComputedNode, LayoutedView } from "@likec4/core/types";
import { GraphvizLayouter, GraphvizWasmAdapter } from "@likec4/layouts";
import { BOX_WIDTH, boxHeight, toSlots, type Detail } from "./box-size";
import type { Box, BoxRole, Diagram, Line } from "./diagram";
import { lineKinds } from "./relation-kinds";

export type Direction = "TB" | "LR";
export type LaidOut = { data: Record<string, unknown>; view: LayoutedView };

const SIZES = ["xs", "sm", "md", "lg", "xl"] as const;
type Size = (typeof SIZES)[number];
type AddElement = (id: string, props: { title: string }) => unknown;

const colors: Record<BoxRole, "primary" | "sky" | "gray" | "slate"> = {
  module: "primary",
  element: "sky",
  outside: "gray",
  attribute: "slate",
};

const childrenOf = (boxes: Box[], id: string): Box[] => boxes.filter((box) => box.parent === id);

const depthOf = (boxes: Box[], id: string): number => {
  const children = childrenOf(boxes, id);
  return children.length === 0 ? 0 : 1 + Math.max(...children.map((child) => depthOf(boxes, child.id)));
};

const levelOf = (boxes: Box[], box: Box): number => {
  const parent = boxes.find((other) => other.id === box.parent);
  return parent === undefined ? 0 : 1 + levelOf(boxes, parent);
};

function toNode(diagram: Diagram, box: Box, size: Size): ComputedNode {
  const children = childrenOf(diagram.boxes, box.id);
  return {
    id: box.id,
    kind: box.role,
    modelRef: box.id,
    parent: box.parent,
    title: box.name,
    tags: [],
    links: [],
    children: children.map((child) => child.id),
    inEdges: diagram.lines.filter((line) => line.to === box.id).map((line) => line.id),
    outEdges: diagram.lines.filter((line) => line.from === box.id).map((line) => line.id),
    shape: "rectangle",
    color: colors[box.role],
    style: children.length === 0 ? { size, sizing: "fixed" } : { opacity: 8, border: "dashed" },
    level: levelOf(diagram.boxes, box),
    depth: depthOf(diagram.boxes, box.id),
  } as unknown as ComputedNode;
}

function toEdge(diagram: Diagram, line: Line): ComputedEdge {
  const kind = lineKinds[line.kind];
  const [from, to] = [line.from, line.to].map((id) => diagram.boxes.find((box) => box.id === id));
  return {
    id: line.id,
    parent: from?.parent === to?.parent ? (from?.parent ?? null) : null,
    source: line.from,
    target: line.to,
    label: line.label,
    relations: [],
    tags: [],
    color: kind.color,
    line: kind.line,
    head: kind.head,
    tail: kind.tail,
  } as unknown as ComputedEdge;
}

/** The elements only. `Builder` refuses relations of an element to itself, so the views get their lines in `layOut`. */
function toModelData(diagram: Diagram) {
  const parentOf = (id: string): string => id.slice(0, Math.max(0, id.lastIndexOf(".")));
  const ids = new Set(diagram.boxes.map((box) => box.id));
  for (const id of ids) if (parentOf(id) !== "") ids.add(parentOf(id));
  const sorted = [...ids].sort((a, b) => a.split(".").length - b.split(".").length);
  const roleOf = (id: string): BoxRole => diagram.boxes.find((box) => box.id === id)?.role ?? "element";
  const titleOf = (id: string): string => diagram.boxes.find((box) => box.id === id)?.name ?? id;
  // `Builder` types its helpers by literal ids, and these come from the model
  const addAll = (helpers: Record<BoxRole, AddElement>, add: (...elements: unknown[]) => unknown): unknown =>
    add(...sorted.map((id) => helpers[roleOf(id)](id, { title: titleOf(id) })));
  const parsed = Builder.specification({
    elements: { module: {}, element: {}, outside: {}, attribute: {} },
    relationships: {},
  })
    .model(addAll as never)
    .build();
  return computeParsedModelData(parsed) as unknown as Record<string, unknown>;
}

export async function layOut(id: string, diagram: Diagram, detail: Detail, direction: Direction): Promise<LaidOut> {
  const leaves = diagram.boxes.filter((box) => childrenOf(diagram.boxes, box.id).length === 0);
  const slots = toSlots(
    leaves.map((box) => boxHeight(box, detail)),
    SIZES.length,
  );
  const sizeOf = (box: Box): Size => SIZES[slots.findIndex((height) => height >= boxHeight(box, detail))] ?? "xl";
  // LikeC4 sizes a box by its own text, and these boxes have more, so the sizes of its theme are set to the heights they need
  const sizes = Object.fromEntries(slots.map((height, index) => [SIZES[index], { width: BOX_WIDTH, height }]));
  const view = {
    _type: "element",
    _stage: "computed",
    id,
    title: id,
    description: null,
    tags: [],
    links: [],
    autoLayout: { direction, rankSep: direction === "LR" ? 60 : 50, nodeSep: 24 },
    hash: JSON.stringify([diagram.boxes, diagram.lines, detail, direction]),
    nodes: diagram.boxes.map((box) => toNode(diagram, box, sizeOf(box))),
    edges: diagram.lines.map((line) => toEdge(diagram, line)),
  } as unknown as ComputedElementView;
  using layouter = new GraphvizLayouter(new GraphvizWasmAdapter());
  const { diagram: laidOut } = await layouter.layout({
    view,
    styles: LikeC4Styles.from({ theme: { sizes } } as never),
  });
  // The editor of LikeC4 takes only a view with this mark as the automatic layout
  return { data: toModelData(diagram), view: { ...laidOut, _layout: "auto" } as LayoutedView };
}

/** The model that the diagram component reads. A saved view, when there is one, replaces the automatic layout. */
export function toLikeC4Model({ data, view }: LaidOut, saved: LayoutedView | undefined): LikeC4Model {
  return LikeC4Model.create({
    ...data,
    _stage: "layouted",
    views: { [view.id]: view },
    ...(saved && { manualLayouts: { [view.id]: saved } }),
  } as never) as unknown as LikeC4Model;
}
