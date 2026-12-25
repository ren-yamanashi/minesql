import { indexOfKey, recordId } from "./layout";
import { findNode, type Key, type Tree, type TreeOp, type TreeRecord } from "./tree";

export type Ghost = { node: string; index: number; key: Key };
export type Move = { from: string; to: string; fromIndexes: number[]; toIndexes: number[] };

/** What one step changed, for the drawing to stress. Ids of records are those of `recordId`. */
export type Changes = {
  records: Set<string>;
  nodes: Set<string>;
  /** Left and right node, joined by a space. */
  links: Set<string>;
  removedLinks: { left: string; right: string }[];
  /** The places that moved records left. */
  ghosts: Ghost[];
  moves: Move[];
  sentences: string[];
};

const linkId = (left: string, right: string): string => `${left} ${right}`;

const linksOf = (tree: Tree) =>
  tree.nodes.flatMap((node) => (node.next === undefined ? [] : [{ left: node.id, right: node.next }]));

const isIn = (links: { left: string; right: string }[], { left, right }: { left: string; right: string }): boolean =>
  links.some((link) => link.left === left && link.right === right);

const keyText = (key: Key): string => (key === "min" ? "最小" : String(key));

export const recordText = (record: TreeRecord): string => keyText(record.key);

const range = (keys: Key[]): string =>
  keys.length === 1 ? keyText(keys[0]) : `${keyText(keys[0])}〜${keyText(keys[keys.length - 1])}`;

function sentenceOf(op: TreeOp, before: Tree, after: Tree): string {
  const page = (id: string): string => `ページ ${findNode(after, id).page}`;
  switch (op.op) {
    case "add-record":
      return op.record.child === undefined
        ? `${page(op.node)} に ${recordText(op.record)} を足した`
        : `${page(op.node)} に、${page(op.record.child)} を指す「${recordText(op.record)}」を足した`;
    case "add-node":
      return `${page(op.beside)} の${op.side === "right" ? "右" : "左"}に、新しい${page(op.node)} を作った`;
    case "move-records":
      return `${range(op.keys)} を ${page(op.from)} から ${page(op.to)} へ移した`;
    case "raise-root":
      return `ルートノード (${page(before.root)}) の中身を新しい${page(op.to)} へ移し、ルートノードを 1 段上げた`;
    case "link":
      return `${op.nodes.map(page).join("、")} を前後につないだ`;
    case "set-last-insert": {
      const { key, direction } = op.lastInsert;
      return `最後の挿入位置を ${keyText(key)} にした${direction === undefined ? "" : `。挿入の方向を「${direction}」にした`}`;
    }
  }
}

function moveOf(op: TreeOp, before: Tree, after: Tree): (Move & { keys: Key[] })[] {
  if (op.op !== "move-records" && op.op !== "raise-root") return [];
  const from = op.op === "raise-root" ? before.root : op.from;
  const keys = op.op === "raise-root" ? findNode(before, from).records.map((record) => record.key) : op.keys;
  return [
    {
      from,
      to: op.to,
      keys,
      fromIndexes: keys.map((key) => indexOfKey(before, from, key)),
      toIndexes: keys.map((key) => indexOfKey(after, op.to, key)),
    },
  ];
}

export function changesOf(before: Tree, after: Tree, ops: readonly TreeOp[]): Changes {
  const moves = ops.flatMap((op) => moveOf(op, before, after));
  const moved = moves.flatMap(({ to, toIndexes }) => toIndexes.map((index) => findNode(after, to).records[index]));
  const added = ops.flatMap((op) => (op.op === "add-record" ? [op.record] : []));
  const [old, now] = [linksOf(before), linksOf(after)];
  return {
    records: new Set([...moved, ...added].map(recordId)),
    nodes: new Set(after.nodes.filter((node) => !before.nodes.some(({ id }) => id === node.id)).map((node) => node.id)),
    links: new Set(now.filter((link) => !isIn(old, link)).map(({ left, right }) => linkId(left, right))),
    removedLinks: old.filter((link) => !isIn(now, link)),
    ghosts: moves.flatMap(({ from, fromIndexes, keys }) =>
      fromIndexes.map((index, at) => ({ node: from, index, key: keys[at] })),
    ),
    moves: moves.map(({ keys: _, ...move }) => move),
    sentences: ops.map((op) => sentenceOf(op, before, after)),
  };
}

export const isChangedLink = (changes: Changes, left: string, right: string): boolean =>
  changes.links.has(linkId(left, right));
