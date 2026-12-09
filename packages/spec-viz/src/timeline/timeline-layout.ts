/** A label of a column at the time it is drawn at, with its height on the screen. */
export interface MeasuredLabel {
  time: number;
  height: number;
}

/**
 * The pixels for one unit of time: the fewest for which the labels of each column, each centered at its time, stay
 * `gap` pixels apart, and no fewer than `least`.
 */
export function timeScale(columns: MeasuredLabel[][], gap: number, least: number): number {
  return Math.max(
    least,
    ...columns.flatMap((labels) => {
      const sorted = labels.toSorted((a, b) => a.time - b.time);
      return sorted.slice(1).flatMap((label, index) => {
        const before = sorted[index];
        const apart = label.time - (before?.time ?? label.time);
        return before && apart > 0 ? [(before.height / 2 + label.height / 2 + gap) / apart] : [];
      });
    }),
  );
}

/**
 * The room above time 0 and below the time `end`, so that every label stays `least` pixels inside the drawing, and
 * no less than `least`.
 */
export function timeMargins(
  columns: MeasuredLabel[][],
  scale: number,
  end: number,
  least: number,
): { top: number; bottom: number } {
  const labels = columns.flat();
  return {
    top: Math.max(least, ...labels.map((label) => label.height / 2 - label.time * scale + least)),
    bottom: Math.max(least, ...labels.map((label) => label.height / 2 - (end - label.time) * scale + least)),
  };
}

/** The horizontal center of the participant `index` of `count` in a column `width` pixels wide. */
export function participantX(index: number, count: number, width: number): number {
  return ((index + 0.5) * width) / Math.max(count, 1);
}

export interface Point {
  x: number;
  y: number;
}

/** The point `share` of the way from `from` to `to`. */
export function along(from: Point, to: Point, share: number): Point {
  return { x: from.x + (to.x - from.x) * share, y: from.y + (to.y - from.y) * share };
}

/**
 * The corners of an arrowhead `length` long and `width` wide with its point at `tip`, pointing the way from `from` to
 * `to` (so that a message just sent points at its receiver), as the points of an SVG polygon.
 */
export function arrowHead(from: Point, to: Point, tip: Point, length: number, width: number): string {
  const dx = to.x - from.x;
  const dy = to.y - from.y;
  const size = Math.hypot(dx, dy) || 1;
  const [ux, uy] = [dx / size, dy / size];
  const base = { x: tip.x - ux * length, y: tip.y - uy * length };
  const corners = [
    tip,
    { x: base.x - uy * (width / 2), y: base.y + ux * (width / 2) },
    {
      x: base.x + uy * (width / 2),
      y: base.y - ux * (width / 2),
    },
  ];
  return corners.map((corner) => `${round(corner.x)},${round(corner.y)}`).join(" ");
}

/** How much room a label keeps: off the lines on its sides, at least wide, and off the column's edges. */
export interface LabelRoom {
  clear: number;
  least: number;
  edge: number;
}

/**
 * The widest a label centered between the lines at `low` and `high` may be in a column `width` pixels wide: between the
 * lines, `room.clear` off each, so that it does not hide where its arrows start and end; or, where that leaves less
 * than `room.least`, as wide as the column but `room.edge` off each of its sides.
 */
export function labelWidth(low: number, high: number, width: number, room: LabelRoom): number {
  const between = high - low - 2 * room.clear;
  if (between >= room.least) return between;
  const center = (low + high) / 2;
  return Math.max(0, 2 * Math.min(center, width - center) - 2 * room.edge);
}

const round = (value: number) => Math.round(value * 100) / 100;
