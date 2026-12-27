import type { TreeNode } from "../operate/tree";
import { nodePageOf, sampleTree } from "./sample";

const DIRECTIONS = { left: "左", right: "右", none: "方向なし" };

const pageOf = (node: TreeNode | undefined): string => (node === undefined ? "無し" : `ページ ${node.page}`);

function fileValues(node: TreeNode): string[][] {
  const { nodes } = sampleTree;
  return [
    ["前のノード", pageOf(nodes.find(({ next }) => next === node.id))],
    ["次のノード", pageOf(nodes.find(({ id }) => id === node.next))],
  ];
}

function pageValues(node: TreeNode): string[][] {
  const { count, slots, direction } = nodePageOf(node);
  return [
    ["レベル", String(node.level)],
    ["レコード数", String(count)],
    ["スロット数", String(slots.length)],
    ["挿入の方向", DIRECTIONS[direction]],
  ];
}

/** What a header of the node says now. */
export function HeaderValues({ node, of }: { node: TreeNode; of: "file" | "page" }) {
  return (
    <dl className="overview-values">
      {(of === "file" ? fileValues(node) : pageValues(node)).map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}
