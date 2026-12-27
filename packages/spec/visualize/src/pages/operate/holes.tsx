import { CELL_HEIGHT, cellAt, cellSize } from "./layout";
import { usedIn } from "./simulate/space";
import type { TreeNode } from "./tree";

/** The places records left, drawn after the records in the order in which inserts look at them. */
export function Holes({ node }: { node: TreeNode }) {
  const { holes, lost } = node;
  const sizes = lost > 0 ? [...holes, lost] : holes;
  return sizes.map((size, at) => {
    const before = sizes.slice(0, at).reduce((cells, one) => cells + one, usedIn(node));
    const { x, y } = cellAt({ x: 0, y: 0 }, before);
    const width = size * cellSize.width;
    const isLost = at >= holes.length;
    return (
      <g key={at} className="operate-hole" transform={`translate(${x} ${y})`}>
        <rect x="2" y="2" width={width - 4} height={CELL_HEIGHT - 4} rx="3" />
        <text x={width / 2} y={CELL_HEIGHT / 2}>
          {isLost ? "余り" : "跡"}
        </text>
      </g>
    );
  });
}
