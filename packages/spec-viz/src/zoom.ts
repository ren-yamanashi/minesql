export interface Rect {
  x: number;
  y: number;
  width: number;
  height: number;
}

/** A transform `p ↦ scale · p + (x, y)`, applied with `transform-origin: 0 0`. */
export interface Transform {
  scale: number;
  x: number;
  y: number;
}

export interface ZoomFrame {
  overview: Transform;
  overviewOpacity: number;
  detail: Transform;
  detailOpacity: number;
}

/**
 * The frame of the zoom from the overview into a node at `progress` (0: the overview as it is, 1: the detail view).
 * `node` is the node's rectangle in the stage (`width` × `height`, origin at its top left).
 *
 * The overview is magnified until the node fills the stage, its center moving to the stage's center; the detail view is
 * attached to it, so it grows out of the node's rectangle. The scale grows geometrically so that the zoom keeps the same
 * speed at every magnification.
 */
export function zoomFrame(node: Rect, stage: { width: number; height: number }, progress: number): ZoomFrame {
  const eased = easeInOut(clamp(progress));
  const target = Math.min(stage.width / node.width, stage.height / node.height);
  const scale = target ** eased;
  const center = { x: node.x + node.width / 2, y: node.y + node.height / 2 };
  const shift = {
    x: eased * (stage.width / 2 - center.x),
    y: eased * (stage.height / 2 - center.y),
  };
  const detailScale = scale / target;
  return {
    overview: { scale, x: center.x * (1 - scale) + shift.x, y: center.y * (1 - scale) + shift.y },
    overviewOpacity: 1 - ramp(eased, 0.45, 0.95),
    detail: {
      scale: detailScale,
      x: center.x + shift.x - (detailScale * stage.width) / 2,
      y: center.y + shift.y - (detailScale * stage.height) / 2,
    },
    detailOpacity: ramp(eased, 0.35, 0.85),
  };
}

export function cssTransform({ scale, x, y }: Transform): string {
  return `translate(${x}px, ${y}px) scale(${scale})`;
}

/** The scale and offset that fit content of the given size in the middle of a box, with a margin around it. */
export function fit(content: { width: number; height: number }, box: { width: number; height: number }, margin = 32) {
  const scale = Math.min((box.width - margin * 2) / content.width, (box.height - margin * 2) / content.height, 1.6);
  return {
    scale,
    x: (box.width - content.width * scale) / 2,
    y: (box.height - content.height * scale) / 2,
  };
}

const clamp = (value: number) => Math.min(1, Math.max(0, value));
const easeInOut = (t: number) => (t < 0.5 ? 2 * t * t : 1 - (-2 * t + 2) ** 2 / 2);
const ramp = (t: number, from: number, to: number) => clamp((t - from) / (to - from));
