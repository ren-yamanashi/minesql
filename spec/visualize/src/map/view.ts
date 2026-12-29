export type Size = { width: number; height: number };
export type Box = Size & { x: number; y: number };

/** The point of the picture in the middle of the window, and how many pixels one unit of the picture takes. */
export type View = { x: number; y: number; scale: number };

const clamp = (value: number, least: number, most: number): number => Math.min(most, Math.max(least, value));

/** Shows the whole box as large as it gets, leaving `right` pixels of the window free beside it. */
export function fit(box: Box, port: Size, right = 0): View {
  const scale = Math.min((port.width - right) / box.width, port.height / box.height);
  return { x: box.x + box.width / 2 + right / 2 / scale, y: box.y + box.height / 2, scale };
}

/** The part of the picture in the window. */
export function visible({ x, y, scale }: View, port: Size): Box {
  const width = port.width / scale;
  const height = port.height / scale;
  return { x: x - width / 2, y: y - height / 2, width, height };
}

export const meets = (a: Box, b: Box): boolean =>
  a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height;

/** Changes the scale while the point under the pointer, given in pixels from the middle of the window, stays. */
export function zoomAt(view: View, factor: number, at: { x: number; y: number }, limits: [number, number]): View {
  const scale = clamp(view.scale * factor, ...limits);
  const moved = 1 / view.scale - 1 / scale;
  return { x: view.x + at.x * moved, y: view.y + at.y * moved, scale };
}

type Wheel = { deltaY: number; deltaMode: number; ctrlKey: boolean; metaKey: boolean };

/**
 * The factor by which a turn of the wheel changes the scale. With `needsKey`, a wheel without the control
 * or the command key gives undefined, and is left to scroll what the picture is in.
 */
export function wheelFactor({ deltaY, deltaMode, ctrlKey, metaKey }: Wheel, needsKey: boolean): number | undefined {
  if (needsKey && !ctrlKey && !metaKey) return undefined;
  // 1 is the mode that counts in lines
  const pixels = deltaMode === 1 ? deltaY * 16 : deltaY;
  // The browser reports a pinch as a wheel with the control key, in much smaller steps
  return Math.exp(-pixels * (ctrlKey ? 0.01 : 0.002));
}

/** Keeps the middle of the window on the picture, so that the reader cannot lose it. */
export const within = (view: View, { x, y, width, height }: Box): View => ({
  ...view,
  x: clamp(view.x, x, x + width),
  y: clamp(view.y, y, y + height),
});

/** The view on the way from one to another, with `t` from 0 to 1, growing by the same rate all along. */
export function between(from: View, to: View, t: number): View {
  const scale = from.scale * (to.scale / from.scale) ** t;
  const whole = 1 / from.scale - 1 / to.scale;
  // The share of the way that keeps one point of the picture still while the scale changes
  const share = Math.abs(to.scale / from.scale - 1) < 0.01 ? t : (1 / from.scale - 1 / scale) / whole;
  return { x: from.x + (to.x - from.x) * share, y: from.y + (to.y - from.y) * share, scale };
}
