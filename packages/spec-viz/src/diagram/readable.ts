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
