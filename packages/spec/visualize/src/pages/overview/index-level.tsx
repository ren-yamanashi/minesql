import { useId } from "react";
import { NODE_HEIGHT } from "../operate/layout";
import { findNode } from "../operate/tree";
import { PartLabel } from "./hint";
import { placeOfNode, size, world } from "./map/scene";
import type { PartName } from "./parts";
import { sampleTree as tree } from "./sample";
import "./index-level.css";

const root = findNode(tree, tree.root);
const rootAt = placeOfNode(root.id);
const topOf = (level: number): number => {
  const node = tree.nodes.find((one) => one.level === level);
  return node === undefined ? 0 : placeOfNode(node.id).y;
};

const PAD = 30;
/** Room under the leaves for the names of the parts in them. */
const FOOT = 56;
const EDGE = 4;

/** The names stand where no pointer to a child passes. */
const segments: { part: PartName; top: number; bottom: number; name: number }[] = [
  {
    part: "ブランチノード用の segment",
    top: topOf(root.level) - PAD,
    bottom: topOf(1) + NODE_HEIGHT + 12,
    name: topOf(root.level) - PAD + 18,
  },
  {
    part: "リーフノード用の segment",
    top: topOf(0) - PAD,
    bottom: topOf(0) + NODE_HEIGHT + FOOT,
    name: topOf(0) + NODE_HEIGHT + FOOT - 18,
  },
];

const CELL = { width: 124, height: 32 };
const KEYS = 210;

/** The columns of a record of each kind of index. The key, which decides the place of the record, comes first. */
const kinds: { part: PartName; y: number; columns: { name: string; isKey: boolean }[] }[] = [
  {
    part: "クラスタ化インデックス",
    y: world.y + 46,
    columns: [
      { name: "主キー", isKey: true },
      { name: "ほかのカラム", isKey: false },
    ],
  },
  {
    part: "セカンダリインデックス",
    y: world.y + 88,
    columns: [
      { name: "キーのカラム", isKey: true },
      { name: "主キー", isKey: true },
    ],
  },
];

function Kinds() {
  return kinds.map(({ part, y, columns }) => {
    const keys = columns.filter(({ isKey }) => isKey).length;
    return (
      <g key={part}>
        <PartLabel x={EDGE + 8} y={y + CELL.height / 2} part={part} />
        {columns.map(({ name, isKey }, at) => (
          <g key={name} className={`overview-column${isKey ? " is-key" : ""}`}>
            <rect x={KEYS + at * CELL.width} y={y} {...CELL} />
            <text className="is-middle" x={KEYS + (at + 0.5) * CELL.width} y={y + CELL.height / 2 + 5}>
              {name}
            </text>
          </g>
        ))}
        {part === "クラスタ化インデックス" && (
          <text className="is-middle" x={KEYS + (keys * CELL.width) / 2} y={y - 8}>
            位置を決めるキー
          </text>
        )}
      </g>
    );
  });
}

const LATCH = { x: size.width - 250, y: world.y + 46 };

/** The index: what it keeps beside the tree, and the segments that the pages of the tree come from. */
export function IndexLevel({ isNamed }: { isNamed: boolean }) {
  const id = useId();
  const middle = rootAt.x + size.nodeWidth / 2;
  const top = world.y + 46;
  return (
    <svg
      className="overview-names overview-index"
      viewBox={`0 0 ${size.width} ${size.height}`}
      aria-label="インデックス"
    >
      <defs>
        <marker id={id} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
          <path d="M 0 0 L 8 4 L 0 8 z" />
        </marker>
      </defs>
      <rect
        className="overview-index-frame"
        x={world.x + EDGE}
        y={world.y + EDGE}
        width={world.width - 2 * EDGE}
        height={world.height - 2 * EDGE}
        rx="10"
      />
      {segments.map(({ part, top: y, bottom, name }) => (
        <g key={part}>
          <rect className="overview-segment" x={EDGE} y={y} width={size.width - 2 * EDGE} height={bottom - y} rx="8" />
          {isNamed && <PartLabel x={size.width - 232} y={name} part={part} />}
        </g>
      ))}
      <path d={`M ${middle} ${top + 36} V ${rootAt.y - 4}`} markerEnd={`url(#${id})`} />
      {isNamed && (
        <>
          <Kinds />
          <rect className="overview-index-value" x={middle - 130} y={top} width="260" height="36" rx="6" />
          <PartLabel x={middle - 118} y={top + 18} part="ルートノードのページ番号" />
          <text className="overview-index-number" x={middle + 102} y={top + 23}>
            {root.page}
          </text>
          <rect className="overview-index-value" x={middle + 150} y={top} width="150" height="36" rx="6" />
          <PartLabel x={middle + 162} y={top + 18} part="インデックス ID" />
          <PartLabel x={LATCH.x} y={LATCH.y + 10} part="B+Tree レベルのラッチ" />
          {["S", "SX", "X"].map((mode, at) => (
            <g key={mode} className={`overview-latch is-${mode.toLowerCase()}`}>
              <rect x={LATCH.x + at * 56} y={LATCH.y + 30} width="48" height="26" rx="4" />
              <text className="is-middle" x={LATCH.x + at * 56 + 24} y={LATCH.y + 48}>
                {mode}
              </text>
            </g>
          ))}
        </>
      )}
    </svg>
  );
}
