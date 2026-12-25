import { useId } from "react";
import { type Changes, isChangedLink, recordText } from "./changes";
import type { TreeStep } from "./example";
import {
  CELL_HEIGHT,
  cellAt,
  cellSize,
  type Frame,
  NODE_HEIGHT,
  type Placed,
  recordId,
  type Scene,
  TITLE_HEIGHT,
} from "./layout";
import { childLine, moveLine, siblingLine } from "./lines";
import { Marks, marksOf } from "./marks";
import type { Tree, TreeNode } from "./tree";

export type MarkStyle = "trace" | "color";

type Props = {
  tree: Tree;
  /** Where things are drawn now, and where they are once nothing moves. */
  scene: Scene;
  settled: Scene;
  frame: Frame;
  title: string;
  markStyle: MarkStyle;
  changes?: Changes;
  step?: TreeStep;
};

const HIDDEN: Placed = { x: 0, y: 0, opacity: 0 };

function kindOf(tree: Tree, node: TreeNode): string {
  if (node.id === tree.root) return node.level === 0 ? "ルート (リーフ)" : "ルート";
  return node.level === 0 ? "リーフ" : "ブランチ";
}

/** Draws one tree in its place, with what the step changed in the accent colour. */
export function TreeView({ tree, scene, settled, frame, title, markStyle, changes, step }: Props) {
  const id = useId();
  const at = (node: string): Placed => scene.nodes.get(node) ?? HIDDEN;
  const settledAt = (node: string): Placed => settled.nodes.get(node) ?? HIDDEN;
  const recordAt = (record: string): Placed => scene.records.get(record) ?? HIDDEN;
  const arrow = (changed: boolean): string => `url(#${id}-${changed ? "changed" : "plain"})`;
  const lineClass = (changed: boolean): string => `tree-animation-line${changed ? " is-changed" : ""}`;
  const stands = (left: string, right: string): boolean => {
    const level = tree.nodes.filter((node) => node.level === tree.nodes.find((one) => one.id === left)?.level);
    return level.findIndex((node) => node.id === right) - level.findIndex((node) => node.id === left) > 1;
  };
  return (
    <svg className="tree-animation-tree" viewBox={`0 0 ${frame.width} ${frame.height}`} role="img" aria-label={title}>
      <defs>
        {["plain", "changed"].map((kind) => (
          <marker
            key={kind}
            id={`${id}-${kind}`}
            className={`tree-animation-arrow is-${kind}`}
            viewBox="0 0 8 8"
            refX="6"
            refY="4"
            markerWidth="7"
            markerHeight="7"
            markerUnits="userSpaceOnUse"
            orient="auto-start-reverse"
          >
            <path d="M 0 0 L 8 4 L 0 8 z" />
          </marker>
        ))}
      </defs>

      {tree.nodes.map((node) => {
        const place = at(node.id);
        const isNew = changes?.nodes.has(node.id) ?? false;
        return (
          <g key={node.id} transform={`translate(${place.x} ${place.y})`} opacity={place.opacity}>
            <rect
              className={`tree-animation-node${isNew ? " is-changed" : ""}`}
              width={frame.nodeWidth}
              height={NODE_HEIGHT}
              rx="4"
            />
            <text className="tree-animation-node-title" x="8" y={TITLE_HEIGHT - 7}>
              {`${kindOf(tree, node)} ページ ${node.page}`}
              {isNew && <tspan className="tree-animation-new"> 新</tspan>}
            </text>
            {Array.from({ length: tree.capacity }, (_, index) => {
              const { x } = cellAt({ x: 0, y: 0 }, index);
              return <rect key={index} className="tree-animation-slot" x={x} y={TITLE_HEIGHT} {...cellSize} />;
            })}
          </g>
        );
      })}

      {markStyle === "trace" &&
        changes?.ghosts.map(({ node, index, key }) => {
          const { x, y } = cellAt(at(node), index);
          return (
            <text
              key={`${node} ${key}`}
              className="tree-animation-ghost"
              x={x + cellSize.width / 2}
              y={y + CELL_HEIGHT / 2}
            >
              {recordText({ key })}
            </text>
          );
        })}
      {markStyle === "trace" &&
        changes?.removedLinks.map(({ left, right }) => (
          <path
            key={`${left} ${right}`}
            className="tree-animation-line is-removed"
            d={siblingLine(at(left), at(right), frame.nodeWidth, stands(left, right))}
          />
        ))}

      {tree.nodes.flatMap((node) => {
        if (node.next === undefined) return [];
        const changed = changes !== undefined && isChangedLink(changes, node.id, node.next);
        const d = siblingLine(at(node.id), at(node.next), frame.nodeWidth, stands(node.id, node.next));
        return [
          <path
            key={`${node.id} next`}
            className={lineClass(changed)}
            d={d}
            markerStart={arrow(changed)}
            markerEnd={arrow(changed)}
          />,
        ];
      })}
      {tree.nodes.flatMap((node) =>
        node.records.flatMap((record) => {
          if (record.child === undefined) return [];
          const changed = changes?.records.has(recordId(record)) ?? false;
          const place = recordAt(recordId(record));
          const d = childLine(place, at(record.child), frame.nodeWidth);
          return [
            <path
              key={record.child}
              className={lineClass(changed)}
              d={d}
              opacity={place.opacity}
              markerEnd={arrow(changed)}
            />,
          ];
        }),
      )}

      {tree.nodes.flatMap((node) =>
        node.records.map((record) => {
          const key = recordId(record);
          const place = recordAt(key);
          const changed = changes?.records.has(key) ?? false;
          return (
            <g
              key={key}
              className={`tree-animation-record${changed ? " is-changed" : ""}`}
              transform={`translate(${place.x} ${place.y})`}
              opacity={place.opacity}
            >
              <rect {...cellSize} />
              <text x={cellSize.width / 2} y={CELL_HEIGHT / 2}>
                {recordText(record)}
              </text>
            </g>
          );
        }),
      )}

      {markStyle === "trace" &&
        changes?.moves.map((move) => (
          <path
            key={`${move.from} ${move.to}`}
            className="tree-animation-move"
            d={moveLine(move, settledAt(move.from), settledAt(move.to))}
            markerEnd={arrow(true)}
          />
        ))}
      <Marks marks={marksOf(tree, step)} scene={scene} />
    </svg>
  );
}
