// LikeC4 draws the relations' titles at 14px: below this zoom they would be smaller than 10px.
export const readableZoom = 10 / 14;

export interface Viewport {
  x: number;
  y: number;
  zoom: number;
}

export interface Box {
  x: number;
  y: number;
  width: number;
  height: number;
}

/** The line of a relation and its label, in the diagram's coordinates, as LikeC4 lays them out. */
export interface RelationLine {
  points: readonly (readonly [number, number])[];
  /** The points the line is drawn through in place of `points`, when it has them. */
  controlPoints?: readonly { x: number; y: number }[] | null;
  labelBBox?: Box | null;
}

/**
 * The box around a diagram's nodes (`nodes`, the box around them) and the lines of its relations with their labels: a
 * line counts by its control points when it has them, else by its points.
 */
export function diagramBounds(nodes: Box, lines: readonly RelationLine[]): Box {
  const corners = [
    { x: nodes.x, y: nodes.y },
    { x: nodes.x + nodes.width, y: nodes.y + nodes.height },
    ...lines.flatMap(({ points, controlPoints, labelBBox }) => [
      ...(controlPoints && controlPoints.length > 0 ? controlPoints : points.map(([x, y]) => ({ x, y }))),
      ...(labelBBox
        ? [
            { x: labelBBox.x, y: labelBBox.y },
            { x: labelBBox.x + labelBBox.width, y: labelBBox.y + labelBBox.height },
          ]
        : []),
    ]),
  ];
  const left = Math.min(...corners.map(({ x }) => x));
  const top = Math.min(...corners.map(({ y }) => y));
  return {
    x: left,
    y: top,
    width: Math.max(...corners.map(({ x }) => x)) - left,
    height: Math.max(...corners.map(({ y }) => y)) - top,
  };
}

/**
 * The viewport that shows a diagram (`bounds`) in a pane `paneWidth` wide at the readable zoom, from its top (below
 * `padding`) and centered across, when the fitted viewport (`fitted`) is smaller than that; undefined when the fitted
 * one is readable. With `fromLeft`, a diagram wider than the pane is shown from its left (after `padding`) instead.
 * The rest of the diagram is reached by panning.
 */
export function readableViewport(
  fitted: Viewport,
  bounds: Box,
  paneWidth: number,
  padding: number,
  fromLeft = false,
): Viewport | undefined {
  if (fitted.zoom >= readableZoom) return undefined;
  const zoom = readableZoom;
  const left = fromLeft && bounds.width * zoom > paneWidth;
  return {
    x: (left ? padding : (paneWidth - bounds.width * zoom) / 2) - bounds.x * zoom,
    y: padding - bounds.y * zoom,
    zoom,
  };
}

/**
 * The height of a pane `paneWidth` wide that shows the whole height of a diagram (`bounds`), with `padding` above and
 * below: at the zoom that fits the diagram across the pane, which LikeC4 does not raise above 1, or at the readable zoom
 * when that zoom is below it (see readableViewport).
 */
export function fittedHeight(bounds: Box, paneWidth: number, padding: number): number {
  const across = Math.min(1, (paneWidth - 2 * padding) / bounds.width);
  return Math.ceil(bounds.height * Math.max(across, readableZoom) + 2 * padding);
}
