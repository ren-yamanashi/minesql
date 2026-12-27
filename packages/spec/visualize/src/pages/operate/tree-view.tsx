import { useId, useState } from "react";
import { Latches } from "./latches";
import {
  cellAt,
  cellSize,
  type Frame as Size,
  NODE_HEIGHT,
  type Placed,
  recordId,
  type Scene,
  TITLE_HEIGHT,
} from "./layout";
import { Holes } from "./holes";
import { childLine, siblingLine } from "./lines";
import { Marks } from "./marks";
import { MIN_HINT, MinHint } from "./min-hint";
import { isChanged, Record } from "./record";
import { neighbours } from "./simulate/edit";
import type { Focus, Latch, SavedPosition } from "./simulate/trace";
import type { Tree, TreeNode, TreeRecord } from "./tree";

type Props = {
  tree: Tree;
  /** The tree of the frame before, which tells what has changed. */
  before: Tree;
  latches: readonly Latch[];
  latchesBefore: readonly Latch[];
  scene: Scene;
  size: Size;
  focus?: Focus;
  saved?: SavedPosition;
  onPick: (key: number) => void;
};

const HIDDEN: Placed = { x: 0, y: 0, opacity: 0 };

function kindOf(tree: Tree, node: TreeNode): string {
  if (node.id === tree.root) return node.level === 0 ? "ルート (リーフ)" : "ルート";
  return node.level === 0 ? "リーフ" : "ブランチ";
}

export function TreeView({ tree, before, latches, latchesBefore, scene, size, focus, saved, onPick }: Props) {
  const id = useId();
  const [hinted, setHinted] = useState<string>();
  const hintedMin = tree.nodes.find((node) => node.id === hinted)?.records.find(({ key }) => key === "min");
  const at = (node: string): Placed => scene.nodes.get(node) ?? HIDDEN;
  const recordAt = (record: TreeRecord): Placed => scene.records.get(recordId(record)) ?? HIDDEN;
  const arrow = (kind: string): string => `url(#${id}-${kind})`;
  return (
    <svg className="operate-tree" viewBox={`0 0 ${size.width} ${size.height}`} role="img" aria-label="B+Tree">
      <defs>
        {["plain", "changed", "followed"].map((kind) => (
          <marker
            key={kind}
            id={`${id}-${kind}`}
            className={`operate-arrow is-${kind}`}
            viewBox="0 0 8 8"
            refX="6"
            refY="4"
            markerWidth="8"
            markerHeight="8"
            markerUnits="userSpaceOnUse"
            orient="auto-start-reverse"
          >
            <path d="M 0 0 L 8 4 L 0 8 z" />
          </marker>
        ))}
      </defs>

      {tree.nodes.map((node) => {
        const { x, y, opacity } = at(node.id);
        const isNew = !before.nodes.some((one) => one.id === node.id);
        const isFocused = focus?.nodes?.includes(node.id) ?? false;
        return (
          <g key={node.id} transform={`translate(${x} ${y})`} opacity={opacity}>
            <rect
              className={`operate-node${isNew ? " is-changed" : ""}${isFocused ? " is-focused" : ""}`}
              // The cells would cover the inner half of the border
              x="-2"
              y="-2"
              width={size.nodeWidth + 4}
              height={NODE_HEIGHT + 4}
              rx="5"
            />
            <text className="operate-node-title" x="8" y={TITLE_HEIGHT - 7}>
              {`${kindOf(tree, node)} ページ ${node.page}`}
              {isNew && <tspan className="operate-new"> 新</tspan>}
            </text>
            {Array.from({ length: tree.capacity }, (_, index) => (
              <rect key={index} className="operate-slot" {...cellAt({ x: 0, y: 0 }, index)} {...cellSize} />
            ))}
            <Holes node={node} />
          </g>
        );
      })}

      {tree.nodes.map((node) => {
        if (node.next === undefined || !tree.nodes.some((one) => one.id === node.next)) return null;
        const isNew = before.nodes.find((one) => one.id === node.id)?.next !== node.next;
        const kind = isNew ? "changed" : "plain";
        const passesBelow = neighbours(tree, node.id).right?.id !== node.next;
        return (
          <path
            key={`${node.id} next`}
            className={`operate-line is-${kind}`}
            d={siblingLine(at(node.id), at(node.next), size.nodeWidth, passesBelow)}
            markerStart={arrow(kind)}
            markerEnd={arrow(kind)}
          />
        );
      })}

      {tree.nodes.flatMap((node) =>
        node.records.map((record) => {
          if (record.child === undefined) return null;
          const isFollowed = focus?.via?.includes(record.child) ?? false;
          const kind = isChanged(before, node.id, record) ? "changed" : isFollowed ? "followed" : "plain";
          return (
            <path
              key={record.child}
              className={`operate-line is-${kind}`}
              d={childLine(recordAt(record), at(record.child), size.nodeWidth)}
              opacity={recordAt(record).opacity}
              markerEnd={arrow(kind)}
            />
          );
        }),
      )}

      {tree.nodes.flatMap((node) =>
        node.records.map((record) => {
          const { x, y, opacity } = recordAt(record);
          const { key } = record;
          const read = [focus?.records, ...(focus?.counted ?? [])];
          const isRead = read.some((some) => some?.node === node.id && some.keys.includes(key));
          const showHint = () => setHinted(node.id);
          const hideHint = () => setHinted(undefined);
          const actions =
            key === "min"
              ? {
                  className: "operate-record is-min",
                  tabIndex: 0,
                  "aria-label": `最小: ${MIN_HINT}`,
                  onPointerEnter: showHint,
                  onPointerLeave: hideHint,
                  onFocus: showHint,
                  onBlur: hideHint,
                }
              : { className: "operate-record", onClick: () => onPick(key) };
          return (
            <g key={recordId(record)} {...actions} transform={`translate(${x} ${y})`} opacity={opacity}>
              <Record record={record} changed={isChanged(before, node.id, record)} read={isRead} />
            </g>
          );
        }),
      )}
      <Marks tree={tree} focus={focus} saved={saved} at={at} />
      <Latches latches={latches} before={latchesBefore} size={size} at={(node) => scene.nodes.get(node)} />
      {hintedMin !== undefined && <MinHint at={recordAt(hintedMin)} size={size} />}
    </svg>
  );
}
