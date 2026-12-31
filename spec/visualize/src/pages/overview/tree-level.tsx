import { memo } from "react";
import { useRoute } from "../../route/route";
import { CELL_HEIGHT, cellSize, NODE_HEIGHT, type Point, recordId } from "../operate/layout";
import { findNode } from "../operate/tree";
import { TreeView } from "../operate/tree-view";
import { PartLabel } from "./hint";
import { IndexLevel } from "./index-level";
import { ORIGIN, placeOfNode, scene, size } from "./map/scene";
import { nodeHref } from "./place";
import { kindOf, sampleTree as tree } from "./sample";
import { UsersLevel } from "./users-level";
import "../operate/tree-view.css";

const at = placeOfNode;

const root = findNode(tree, tree.root);
const leaves = tree.nodes.filter(({ level }) => level === 0);
const levels = [root, ...tree.nodes.filter(({ id, level }) => id !== tree.root && level > 0).slice(0, 1), leaves[0]];

const middleOf = (node: string, record: number): Point => {
  const place = scene.records.get(recordId(findNode(tree, node).records[record])) ?? ORIGIN;
  return { x: place.x + cellSize.width / 2, y: place.y };
};
const pointer = middleOf(root.id, root.records.length - 1);
const record = middleOf(leaves[2].id, 1);
const named = at(leaves[0].id === root.id ? root.id : (levels[1].next ?? levels[1].id));
const gap = {
  x: (at(leaves[0].id).x + size.nodeWidth + at(leaves[1].id).x) / 2,
  y: at(leaves[0].id).y + NODE_HEIGHT - CELL_HEIGHT / 2,
};

/** The names of the parts over the tree, and the nodes as links to their insides. */
function Names({ isNamed }: Props) {
  const route = useRoute();
  return (
    <svg className="overview-names" viewBox={`0 0 ${size.width} ${size.height}`} aria-label="部品の名前">
      {isNamed && (
        <>
          {levels.map((node) => (
            <g key={node.id} transform={`translate(8 ${at(node.id).y + NODE_HEIGHT / 2})`}>
              <PartLabel x={0} y={-9} part={kindOf(tree, node)} />
              <text y="13">レベル {node.level}</text>
            </g>
          ))}
          <path d={`M ${pointer.x + cellSize.width / 2 + 2} ${pointer.y + 16} H ${pointer.x + 110}`} />
          <path d={`M ${at(root.id).x - 4} ${pointer.y + 16} h -24`} />
          <PartLabel x={at(root.id).x - 84} y={pointer.y + 16} part="最小" />
          <PartLabel x={pointer.x + 116} y={pointer.y + 16} part="ノードポインタ" />
          <path d={`M ${named.x + size.nodeWidth + 4} ${named.y + 16} h 24`} />
          <PartLabel x={named.x + size.nodeWidth + 34} y={named.y + 16} part="ノード" />
          <path d={`M ${record.x} ${record.y + CELL_HEIGHT + 2} v 16`} />
          <PartLabel x={record.x} y={record.y + CELL_HEIGHT + 30} part="レコード" isCentered />
          <path d={`M ${gap.x} ${gap.y + 6} v 28`} />
          <text className="is-middle" x={gap.x} y={gap.y + 48}>
            前後のノードを指し合う
          </text>
        </>
      )}
      {tree.nodes.map((node) => (
        <a key={node.id} href={nodeHref(route, node.id)} aria-label={`${kindOf(tree, node)} ページ ${node.page} の中`}>
          <rect
            className="overview-link"
            x={at(node.id).x - 3}
            y={at(node.id).y - 3}
            width={size.nodeWidth + 6}
            height={NODE_HEIGHT + 6}
            rx="6"
          />
        </a>
      ))}
    </svg>
  );
}

type Props = {
  /** Whether the names are shown, which would be in the way when the reader is close to a node. */
  isNamed: boolean;
};

export const TreeLevel = memo(function TreeLevel({ isNamed }: Props) {
  return (
    <div className="overview-figure">
      <UsersLevel />
      <IndexLevel isNamed={isNamed} />
      <TreeView
        tree={tree}
        before={tree}
        latches={[]}
        latchesBefore={[]}
        scene={scene}
        size={size}
        onPick={() => undefined}
      />
      <Names isNamed={isNamed} />
    </div>
  );
});
