import { useRoute } from "../../route/route";
import { CELL_HEIGHT, cellSize, NODE_HEIGHT, type Point, recordId } from "../operate/layout";
import { frameOf, placeTree } from "../operate/place";
import { findNode } from "../operate/tree";
import { TreeView } from "../operate/tree-view";
import { PartLabel } from "./hint";
import { nodeHref } from "./place";
import { kindOf, sampleTree as tree } from "./sample";
import "../operate/tree-view.css";

/** Room on the left for the names of the levels. The tree stands in the middle, so the right gets as much. */
const NAMES = 90;

const frame = frameOf([tree]);
const size = { ...frame, width: frame.width + 2 * NAMES };
const scene = placeTree(tree, size);
const ORIGIN: Point = { x: 0, y: 0 };
const at = (id: string): Point => scene.nodes.get(id) ?? ORIGIN;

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
function Names() {
  const route = useRoute();
  return (
    <svg className="overview-names" viewBox={`0 0 ${size.width} ${size.height}`} aria-label="部品の名前">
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

export function TreeLevel() {
  return (
    <>
      <p className="overview-lead">1 つの B+Tree が 1 つのインデックスになる。ノードを押すと、その中を見られる</p>
      <div className="overview-figure is-tree">
        <TreeView
          tree={tree}
          before={tree}
          latches={[]}
          latchesBefore={[]}
          scene={scene}
          size={size}
          onPick={() => undefined}
        />
        <Names />
      </div>
    </>
  );
}
