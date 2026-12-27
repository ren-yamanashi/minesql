import "./latched-tree.css";

type Mode = "S" | "SX" | "X";

/** The latches in the order they are taken: of the whole tree, of the path from the root, and of the leaf nodes. */
export type Taken = { tree: Mode; root: Mode; branch: Mode; leaves: [Mode | undefined, Mode, Mode | undefined] };

type Box = { x: number; y: number; mode?: Mode };

const WIDTH = 72;
const HEIGHT = 34;
const LEAF_Y = 170;

export function LatchedTree({ tree, root, branch, leaves }: Taken) {
  const top: Box[] = [
    { x: 114, y: 44, mode: root },
    { x: 114, y: 107, mode: branch },
  ];
  const bottom: Box[] = leaves.map((mode, at) => ({ x: 22 + at * 92, y: LEAF_Y, mode }));
  const boxes = [...top, ...bottom];
  const taken = boxes.filter(({ mode }) => mode !== undefined);
  return (
    <svg className="latched-tree" viewBox="0 0 300 224" width="300" role="img" aria-label="ラッチを取る順">
      <rect className={`latched-tree-frame is-${tree}`} x="4" y="14" width="292" height="204" rx="8" />
      <Tag x={14} y={14} mode={tree} order={1} />
      <text className="latched-tree-name" x="14" y="40">
        ツリー全体
      </text>
      <path d={`M150 78 V107 M150 141 V${LEAF_Y} M150 155 H58 V${LEAF_Y} M150 155 H242 V${LEAF_Y}`} />
      {boxes.map((box) => (
        <g key={`${box.x} ${box.y}`}>
          <rect
            className={`latched-tree-node is-${box.mode}`}
            x={box.x}
            y={box.y}
            width={WIDTH}
            height={HEIGHT}
            rx="4"
          />
          {box.mode !== undefined && (
            <Tag x={box.x + 13} y={box.y + HEIGHT / 2} mode={box.mode} order={taken.indexOf(box) + 2} />
          )}
        </g>
      ))}
    </svg>
  );
}

function Tag({ x, y, mode, order }: { x: number; y: number; mode: Mode; order: number }) {
  return (
    <g className={`latched-tree-tag is-${mode}`} transform={`translate(${x} ${y})`}>
      <rect y="-10" width="46" height="20" rx="4" />
      <text x="23">
        {order}. {mode}
      </text>
    </g>
  );
}
