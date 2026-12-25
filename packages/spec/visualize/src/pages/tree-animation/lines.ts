import { CELL_HEIGHT, cellAt, cellSize, NODE_HEIGHT, type Point } from "./layout";
import type { Move } from "./changes";

/** The space for the arrowhead before the node a line points at. */
const TIP = 3;
const PASS_DEPTH = 18;
const MOVE_DEPTH = 58;

/** From the bottom of a node pointer to the top of the child. */
export function childLine(record: Point, child: Point, nodeWidth: number): string {
  const from = { x: record.x + cellSize.width / 2, y: record.y + CELL_HEIGHT };
  const to = { x: child.x + nodeWidth / 2, y: child.y - TIP };
  const bend = (to.y - from.y) * 0.5;
  return `M ${from.x} ${from.y} C ${from.x} ${from.y + bend} ${to.x} ${to.y - bend} ${to.x} ${to.y}`;
}

/** Between two neighbours of a level. The line passes below a node that stands between them. */
export function siblingLine(left: Point, right: Point, nodeWidth: number, passesBelow: boolean): string {
  const from = left.x + nodeWidth;
  const y = left.y + NODE_HEIGHT - CELL_HEIGHT / 2;
  if (!passesBelow) return `M ${from + TIP} ${y} H ${right.x - TIP}`;
  const bottom = left.y + NODE_HEIGHT + PASS_DEPTH;
  return `M ${from + TIP} ${y} H ${from + 12} V ${bottom} H ${right.x - 12} V ${y} H ${right.x - TIP}`;
}

const middle = (indexes: number[]): number => (indexes[0] + indexes[indexes.length - 1] + 1) / 2;

/** From the cells that records left to the cells they moved to. */
export function moveLine(move: Move, from: Point, to: Point): string {
  const start = { x: cellAt(from, middle(move.fromIndexes)).x, y: from.y + NODE_HEIGHT };
  const end = { x: cellAt(to, middle(move.toIndexes)).x, y: to.y + NODE_HEIGHT };
  if (from.y !== to.y) return `M ${start.x} ${start.y + TIP} L ${end.x} ${to.y - TIP}`;
  const depth = start.y + MOVE_DEPTH;
  return `M ${start.x} ${start.y + TIP} C ${start.x} ${depth} ${end.x} ${depth} ${end.x} ${end.y + TIP}`;
}
