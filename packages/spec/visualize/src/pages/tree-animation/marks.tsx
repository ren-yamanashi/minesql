import type { TreeStep } from "./example";
import { cellAt, cellSize, indexOfKey, NODE_HEIGHT, type Scene } from "./layout";
import { findNode, type Tree } from "./tree";

type Kind = "last" | "position" | "cut";
/** `cells` is the distance from the left end of the node, counted in cells. */
export type Mark = { kind: Kind; node: string; cells: number; label: string; changed?: boolean };

const FIRST_DEPTH = 16;
const ROW = 18;

export function marksOf(tree: Tree, step?: TreeStep): Mark[] {
  const marks = tree.nodes.flatMap(({ id, level, lastInsert }): Mark[] => {
    if (level > 0 || lastInsert === undefined) return [];
    const changed = step?.ops.some((op) => op.op === "set-last-insert" && op.node === id);
    return [
      { kind: "last", node: id, cells: indexOfKey(tree, id, lastInsert.key) + 0.5, label: "最後の挿入", changed },
    ];
  });
  if (step?.position !== undefined) {
    const { node, after, label } = step.position;
    marks.push({ kind: "position", node, cells: indexOfKey(tree, node, after) + 1, label });
  }
  if (step?.cut !== undefined) {
    const { node, before } = step.cut;
    const cells = before === "end" ? findNode(tree, node).records.length : indexOfKey(tree, node, before);
    marks.push({ kind: "cut", node, cells, label: "ここで分ける" });
  }
  return marks;
}

/** Labels stand to the right of their lines, so the line of a mark further left has to be the longer one. */
export function depthOf(mark: Mark, marks: readonly Mark[]): number {
  const sorted = marks.filter(({ node }) => node === mark.node).sort((a, b) => b.cells - a.cells);
  return FIRST_DEPTH + sorted.indexOf(mark) * ROW;
}

export function Marks({ marks, scene }: { marks: readonly Mark[]; scene: Scene }) {
  return marks.map((mark) => {
    const place = scene.nodes.get(mark.node) ?? { x: 0, y: 0 };
    const depth = depthOf(mark, marks);
    return (
      <g
        key={`${mark.kind} ${mark.node}`}
        className={`tree-animation-mark is-${mark.kind}${mark.changed ? " is-changed" : ""}`}
        transform={`translate(${cellAt(place, mark.cells).x} ${place.y + NODE_HEIGHT})`}
      >
        <path d={`M 0 ${mark.kind === "cut" ? -cellSize.height : 2} V ${depth}`} />
        <text x="5" y={depth}>
          {mark.label}
        </text>
      </g>
    );
  });
}
