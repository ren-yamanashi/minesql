import { type Box, fit, type Size, type View } from "../../../map/view";

/** The smallest scale at which the text of a step is still read with ease. */
export const LEAST_READABLE = 0.8;

/** The scale that shows the whole width of the chart, neither larger than it is drawn nor too small to read. */
export const openingScale = (world: Box, width: number): number =>
  Math.min(1, Math.max(LEAST_READABLE, width / world.width));

/**
 * The view that a chart opens with: all of it where it fits in the window, and its top otherwise,
 * around `start`, the middle of the first step from the left, where it is wider than the window.
 */
export function openingView(world: Box, port: Size, start: number): View {
  const scale = openingScale(world, port.width);
  const half = { x: port.width / 2 / scale, y: port.height / 2 / scale };
  const right = world.x + world.width;
  return {
    scale,
    x:
      world.width <= 2 * half.x
        ? world.x + world.width / 2
        : Math.min(right - half.x, Math.max(world.x + half.x, start)),
    y: world.height <= 2 * half.y ? world.y + world.height / 2 : world.y + half.y,
  };
}

/** The view of the whole chart, no larger than it is drawn. */
export function wholeView(world: Box, port: Size): View {
  const view = fit(world, port);
  return { ...view, scale: Math.min(1, view.scale) };
}

/** The share of the height of the window by which the chart goes on, so that the reader finds the last steps again. */
const STEP_DOWN = 0.8;

/** The view of the part further down the chart, no further than its bottom. */
export function lowerView(world: Box, port: Size, view: View): View {
  const height = port.height / view.scale;
  return { ...view, y: Math.min(world.y + world.height - height / 2, view.y + STEP_DOWN * height) };
}

/** How many of the boxes reach below the part of the chart in the window. */
export const countBelow = (boxes: Box[], seen: Box): number =>
  boxes.filter(({ y, height }) => y + height > seen.y + seen.height).length;
