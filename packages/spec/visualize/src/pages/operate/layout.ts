import type { TreeRecord } from "./tree";

export const TITLE_HEIGHT = 22;
export const CELL_HEIGHT = 32;
export const NODE_HEIGHT = TITLE_HEIGHT + CELL_HEIGHT;
const CELL_WIDTH = 36;

export type Point = { x: number; y: number };
export type Placed = Point & { opacity: number };

/** Where everything of one tree stands. The ids of records are unique in a tree and survive a move. */
export type Scene = { nodes: Map<string, Placed>; records: Map<string, Placed> };

export type Frame = { width: number; height: number; nodeWidth: number };

/** A node pointer keeps its child when it moves, and the same key can stand in a leaf and in a branch. */
export const recordId = (record: TreeRecord): string =>
  record.child === undefined ? `key:${record.key}` : `child:${record.child}`;

export const cellAt = (node: Point, index: number): Point => ({
  x: node.x + index * CELL_WIDTH,
  y: node.y + TITLE_HEIGHT,
});

export const cellSize = { width: CELL_WIDTH, height: CELL_HEIGHT };

/** How far above its place a record that comes in starts. */
const DROP = 26;

const mix = (from: number, to: number, t: number): number => from + (to - from) * t;

function mixPlaces(from: Map<string, Placed>, to: Map<string, Placed>, t: number, drop: number): Map<string, Placed> {
  return new Map(
    [...to].map(([id, place]) => {
      const start = from.get(id) ?? { x: place.x, y: place.y - drop, opacity: 0 };
      return [
        id,
        { x: mix(start.x, place.x, t), y: mix(start.y, place.y, t), opacity: mix(start.opacity, place.opacity, t) },
      ];
    }),
  );
}

/** The scene on the way from one to another, with `t` from 0 to 1. */
export function mixScenes(from: Scene, to: Scene, t: number): Scene {
  return { nodes: mixPlaces(from.nodes, to.nodes, t, 0), records: mixPlaces(from.records, to.records, t, DROP) };
}
