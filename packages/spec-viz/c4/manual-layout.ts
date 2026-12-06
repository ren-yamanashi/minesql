import type { DiagramEdge, DiagramNode, LayoutedView } from "likec4/core/types";
import { controlPoints } from "./drawio-route.ts";
import {
  type Box,
  type DrawioDiagram,
  type DrawioEdge,
  type DrawioVertex,
  drawioTabs,
  type Point,
  readDrawio,
} from "./drawio.ts";

const margin = 8;

/**
 * The view `view` (laid out by LikeC4) with the boxes of its elements and the lines of its relations as in the draw.io
 * drawing: the manual layout LikeC4 reads from `<view id>.likec4.snap`. A box matches the element whose view it opens
 * (`likec4NavigateTo`), or, when it opens none, the element with its title; a line matches the relation between the
 * elements of its ends with its label. Throws, listing them, when a box or a line matches no element or relation, or
 * an element or a relation has no box or line.
 */
export function manualLayout(view: LayoutedView, drawing: DrawioDiagram): LayoutedView {
  const errors = [...drawing.unknown];
  const nodeOfCell = matchNodes(view.nodes, drawing.vertices, errors);
  const edgeOfCell = matchEdges(view.edges, drawing.edges, nodeOfCell, errors);
  if (errors.length > 0) {
    throw new Error(`the draw.io drawing does not match the view ${view.id}:\n  ${errors.join("\n  ")}`);
  }

  const boxes = new Map(drawing.vertices.map((vertex) => [nodeOfCell.get(vertex.cellId) ?? "", vertex.box]));
  const lines = new Map(
    drawing.edges.map((edge) => {
      const relation = edgeOfCell.get(edge.cellId) as DiagramEdge;
      const source = boxes.get(relation.source) as Box;
      const target = boxes.get(relation.target) as Box;
      const points = controlPoints(edge, source, target);
      const route = [border(source, points[0] as Point), ...points, border(target, points.at(-1) as Point)];
      const label = relation.labelBBox && centeredAt(halfway(route), relation.labelBBox);
      return [relation.id, { points, route, label }];
    }),
  );

  const extent = [
    ...[...boxes.values()].flatMap((box) => [box, { x: box.x + box.width, y: box.y + box.height }]),
    ...[...lines.values()].flatMap(({ points, label }) =>
      label ? [...points, label, { x: label.x + label.width, y: label.y + label.height }] : points,
    ),
  ];
  const left = Math.min(...extent.map((point) => point.x)) - margin;
  const top = Math.min(...extent.map((point) => point.y)) - margin;
  const at = (point: Point) => ({ x: Math.round(point.x - left), y: Math.round(point.y - top) });
  const sized = (box: Box) => ({ ...at(box), width: Math.round(box.width), height: Math.round(box.height) });

  // A view laid out while a manual layout exists records how it differs from it: that is not part of a layout.
  const {
    drifts: _viewDrifts,
    _layout: _layoutType,
    ...auto
  } = view as LayoutedView & { drifts?: unknown; _layout?: unknown };
  return {
    ...auto,
    nodes: view.nodes.map(({ drifts: _drifts, ...node }): DiagramNode => ({
      ...node,
      ...sized(boxes.get(node.id) as Box),
    })),
    edges: view.edges.map(({ drifts: _drifts, ...edge }): DiagramEdge => {
      const line = lines.get(edge.id);
      if (!line) return edge;
      return {
        ...edge,
        points: bezier(line.route.map(at)),
        controlPoints: line.points.map(at) as DiagramEdge["controlPoints"],
        ...(line.label ? { labelBBox: sized(line.label) } : {}),
      };
    }),
    bounds: {
      x: 0,
      y: 0,
      width: Math.round(Math.max(...extent.map((point) => point.x)) - left + margin),
      height: Math.round(Math.max(...extent.map((point) => point.y)) - top + margin),
    },
  } as LayoutedView;
}

/**
 * The manual layout of the view of each tab of a draw.io file (or of the tabs named `only`): the view whose title is
 * the tab's name. Throws, listing every tab that names no view or one view more than once and every mismatch of the
 * tabs' drawings (see manualLayout).
 */
export function tabLayouts(views: LayoutedView[], xml: string, only: string[] = []): LayoutedView[] {
  const tabs = drawioTabs(xml);
  const errors = only.filter((name) => !tabs.includes(name)).map((name) => `no tab named ${name}`);
  const layouts: LayoutedView[] = [];
  for (const tab of tabs.filter((name) => only.length === 0 || only.includes(name))) {
    const matches = views.filter((view) => view.title === tab);
    const [view] = matches;
    if (matches.length !== 1 || !view) {
      errors.push(`the tab ${tab} matches ${matches.length} views`);
      continue;
    }
    try {
      layouts.push(manualLayout(view, readDrawio(xml, tab)));
    } catch (error) {
      errors.push(error instanceof Error ? error.message : String(error));
    }
  }
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return layouts;
}

function matchNodes(nodes: readonly DiagramNode[], vertices: DrawioVertex[], errors: string[]): Map<string, string> {
  const nodeOfCell = new Map<string, string>();
  for (const vertex of vertices) {
    const matches = nodes.filter((node) =>
      vertex.navigateTo ? node.navigateTo === vertex.navigateTo : node.title === vertex.title,
    );
    const [node] = matches;
    if (matches.length !== 1 || !node) {
      errors.push(`box ${vertex.cellId} '${vertex.title}' matches ${matches.length} elements`);
    } else if ([...nodeOfCell.values()].includes(node.id)) {
      errors.push(`box ${vertex.cellId} '${vertex.title}' matches the element ${node.id} another box matches`);
    } else {
      nodeOfCell.set(vertex.cellId, node.id);
    }
  }
  const drawn = new Set(nodeOfCell.values());
  for (const node of nodes) {
    if (!drawn.has(node.id)) errors.push(`element ${node.id} '${node.title}' has no box`);
  }
  return nodeOfCell;
}

function matchEdges(
  edges: readonly DiagramEdge[],
  lines: DrawioEdge[],
  nodeOfCell: Map<string, string>,
  errors: string[],
): Map<string, DiagramEdge> {
  const edgeOfCell = new Map<string, DiagramEdge>();
  for (const line of lines) {
    const source = nodeOfCell.get(line.source);
    const target = nodeOfCell.get(line.target);
    const matches = edges.filter(
      (edge) => edge.source === source && edge.target === target && (edge.label ?? "") === line.label,
    );
    const [edge] = matches;
    const name = `line ${line.cellId} ${source ?? line.source} -> ${target ?? line.target} '${line.label}'`;
    if (matches.length !== 1 || !edge) errors.push(`${name} matches ${matches.length} relations`);
    else if ([...edgeOfCell.values()].includes(edge)) errors.push(`${name} matches a relation another line matches`);
    else edgeOfCell.set(line.cellId, edge);
  }
  const drawn = new Set(edgeOfCell.values());
  for (const edge of edges) {
    if (!drawn.has(edge)) errors.push(`relation ${edge.source} -> ${edge.target} '${edge.label ?? ""}' has no line`);
  }
  return edgeOfCell;
}

/** Where the line from the box's center toward `point` crosses the box's side. */
function border(box: Box, point: Point): Point {
  const center = { x: box.x + box.width / 2, y: box.y + box.height / 2 };
  const dx = point.x - center.x;
  const dy = point.y - center.y;
  const scale = Math.min(Math.abs(box.width / 2 / dx), Math.abs(box.height / 2 / dy));
  return Number.isFinite(scale) ? { x: center.x + dx * scale, y: center.y + dy * scale } : center;
}

/** The point halfway along the polyline. */
function halfway(route: Point[]): Point {
  const lengths = route.slice(1).map((point, index) => distance(route[index] as Point, point));
  let rest = lengths.reduce((sum, length) => sum + length, 0) / 2;
  for (const [index, length] of lengths.entries()) {
    const from = route[index] as Point;
    const to = route[index + 1] as Point;
    if (rest <= length) {
      const t = length === 0 ? 0 : rest / length;
      return { x: from.x + (to.x - from.x) * t, y: from.y + (to.y - from.y) * t };
    }
    rest -= length;
  }
  return route.at(-1) as Point;
}

function distance(a: Point, b: Point): number {
  return Math.hypot(b.x - a.x, b.y - a.y);
}

function centeredAt(point: Point, size: { width: number; height: number }): Box {
  return { x: point.x - size.width / 2, y: point.y - size.height / 2, width: size.width, height: size.height };
}

/** The polyline as LikeC4's Bézier points: each segment a curve with its controls on the segment. */
function bezier(route: Point[]): DiagramEdge["points"] {
  const [first, ...rest] = route as [Point, ...Point[]];
  const points: DiagramEdge["points"] = [[first.x, first.y]];
  let from = first;
  for (const to of rest) {
    const third = (n: number) =>
      [Math.round(from.x + ((to.x - from.x) * n) / 3), Math.round(from.y + ((to.y - from.y) * n) / 3)] as const;
    points.push(third(1), third(2), [to.x, to.y]);
    from = to;
  }
  return points;
}
