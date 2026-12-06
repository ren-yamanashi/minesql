import type { ReactLikeC4Props } from "likec4/react";

export type XYFlow = Parameters<NonNullable<ReactLikeC4Props["onInitialized"]>>[0]["xyflow"];

/** Where an element is on the screen (client coordinates). */
export interface ScreenRect {
  left: number;
  top: number;
  width: number;
  height: number;
}

const shown = new Map<string, XYFlow>();
const waiting = new Map<string, ((xyflow: XYFlow) => void)[]>();

/** Records that the diagram of the view is drawn and fitted. */
export function diagramShown(viewId: string, xyflow: XYFlow): void {
  shown.set(viewId, xyflow);
  for (const resolve of waiting.get(viewId) ?? []) resolve(xyflow);
  waiting.delete(viewId);
}

export function diagramHidden(viewId: string, xyflow: XYFlow): void {
  if (shown.get(viewId) === xyflow) shown.delete(viewId);
}

export function shownDiagram(viewId: string): XYFlow | undefined {
  return shown.get(viewId);
}

/** Resolves once the diagram of the view is drawn. */
export function diagramOf(viewId: string): Promise<XYFlow> {
  const current = shown.get(viewId);
  if (current) return Promise.resolve(current);
  return new Promise((resolve) => waiting.set(viewId, [...(waiting.get(viewId) ?? []), resolve]));
}

/** Where the element that opens the view (`navigateTo`) is drawn in the diagram, if it has one. */
export function opener(xyflow: XYFlow, viewId: string): ScreenRect | undefined {
  const node = xyflow
    .getNodes()
    .find((candidate) => "navigateTo" in candidate.data && candidate.data.navigateTo === viewId);
  const internal = node && xyflow.getInternalNode(node.id);
  if (!internal) return undefined;
  const { zoom } = xyflow.getViewport();
  const { x, y } = xyflow.flowToScreenPosition(internal.internals.positionAbsolute);
  // A diagram just drawn has not measured its nodes yet: the size LikeC4's layout gives the node stands for it.
  const width = internal.measured.width ?? internal.width ?? internal.initialWidth ?? 0;
  const height = internal.measured.height ?? internal.height ?? internal.initialHeight ?? 0;
  return { left: x, top: y, width: width * zoom, height: height * zoom };
}

/** Where the line of the relation between the elements `ends` (either way) is drawn in the diagram, with its label. */
export function relationLine(xyflow: XYFlow, [a, b]: readonly [string, string]): ScreenRect | undefined {
  const edge = xyflow
    .getEdges()
    .find(
      (candidate) =>
        (candidate.source === a && candidate.target === b) || (candidate.source === b && candidate.target === a),
    );
  if (!edge?.data) return undefined;
  const { points, labelBBox } = edge.data;
  const corners = [
    ...points.map(([x, y]) => ({ x, y })),
    ...(labelBBox
      ? [
          { x: labelBBox.x, y: labelBBox.y },
          { x: labelBBox.x + labelBBox.width, y: labelBBox.y + labelBBox.height },
        ]
      : []),
  ];
  const topLeft = xyflow.flowToScreenPosition({
    x: Math.min(...corners.map((corner) => corner.x)),
    y: Math.min(...corners.map((corner) => corner.y)),
  });
  const bottomRight = xyflow.flowToScreenPosition({
    x: Math.max(...corners.map((corner) => corner.x)),
    y: Math.max(...corners.map((corner) => corner.y)),
  });
  return { left: topLeft.x, top: topLeft.y, width: bottomRight.x - topLeft.x, height: bottomRight.y - topLeft.y };
}
