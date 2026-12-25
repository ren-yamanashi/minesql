/** "min" is the leftmost node pointer of a level, which counts as smaller than any key. */
export type Key = number | "min";

export type TreeRecord = { key: Key; child?: string };

export type LastInsert = { key: Key; direction?: "右" | "左" | "方向なし" };

/** `next` stands for the page numbers of both neighbours: the previous one is always its mirror. */
export type TreeNode = {
  id: string;
  page: number;
  level: number;
  records: TreeRecord[];
  next?: string;
  lastInsert?: LastInsert;
};

/** The nodes of one level are listed from left to right. */
export type Tree = { root: string; capacity: number; nodes: TreeNode[] };

export type TreeOp =
  | { op: "add-record"; node: string; record: TreeRecord }
  | { op: "add-node"; node: string; page: number; beside: string; side: "left" | "right" }
  | { op: "move-records"; from: string; to: string; keys: Key[] }
  | { op: "raise-root"; to: string; page: number }
  | { op: "link"; nodes: string[] }
  | { op: "set-last-insert"; node: string; lastInsert: LastInsert };

export function findNode(tree: Tree, id: string): TreeNode {
  const node = tree.nodes.find((candidate) => candidate.id === id);
  if (node === undefined) throw new Error(`no node: ${id}`);
  return node;
}

const rank = (key: Key): number => (key === "min" ? Number.NEGATIVE_INFINITY : key);

function replace(tree: Tree, changed: TreeNode): Tree {
  return { ...tree, nodes: tree.nodes.map((node) => (node.id === changed.id ? changed : node)) };
}

function addRecords(tree: Tree, id: string, added: TreeRecord[]): Tree {
  const node = findNode(tree, id);
  const records = [...node.records, ...added].sort((a, b) => rank(a.key) - rank(b.key));
  if (records.length > tree.capacity) throw new Error(`${id} holds more than ${tree.capacity} records`);
  if (new Set(records.map((record) => record.key)).size < records.length) throw new Error(`${id} holds a key twice`);
  return replace(tree, { ...node, records });
}

function addNode(tree: Tree, added: TreeNode, beside: string, side: "left" | "right"): Tree {
  if (tree.nodes.some((node) => node.id === added.id)) throw new Error(`node exists: ${added.id}`);
  const at = tree.nodes.indexOf(findNode(tree, beside)) + (side === "right" ? 1 : 0);
  return { ...tree, nodes: [...tree.nodes.slice(0, at), added, ...tree.nodes.slice(at)] };
}

function moveRecords(tree: Tree, from: string, to: string, keys: Key[]): Tree {
  const source = findNode(tree, from);
  const moved = source.records.filter((record) => keys.includes(record.key));
  if (moved.length !== keys.length) throw new Error(`${from} lacks some of ${keys.join(", ")}`);
  const kept = source.records.filter((record) => !keys.includes(record.key));
  // The specification does not say what the last insert of a node is after its records move
  return addRecords(replace(tree, { ...source, records: kept, lastInsert: undefined }), to, moved);
}

function raiseRoot(tree: Tree, to: string, page: number): Tree {
  const root = findNode(tree, tree.root);
  const child: TreeNode = { id: to, page, level: root.level, records: [] };
  const raised = replace(addNode(tree, child, root.id, "right"), { ...root, level: root.level + 1 });
  return moveRecords(
    raised,
    root.id,
    to,
    root.records.map((record) => record.key),
  );
}

function link(tree: Tree, ids: string[]): Tree {
  return ids.slice(0, -1).reduce((linked, id, index) => {
    return replace(linked, { ...findNode(linked, id), next: findNode(linked, ids[index + 1]).id });
  }, tree);
}

export function applyOp(tree: Tree, op: TreeOp): Tree {
  switch (op.op) {
    case "add-record":
      return addRecords(tree, op.node, [op.record]);
    case "add-node": {
      const added = { id: op.node, page: op.page, level: findNode(tree, op.beside).level, records: [] };
      return addNode(tree, added, op.beside, op.side);
    }
    case "move-records":
      return moveRecords(tree, op.from, op.to, op.keys);
    case "raise-root":
      return raiseRoot(tree, op.to, op.page);
    case "link":
      return link(tree, op.nodes);
    case "set-last-insert":
      return replace(tree, { ...findNode(tree, op.node), lastInsert: op.lastInsert });
  }
}

/** The tree before the first step, followed by the tree after each step. */
export function treesOf(initial: Tree, steps: readonly { ops: TreeOp[] }[]): Tree[] {
  const trees = [initial];
  for (const step of steps) trees.push(step.ops.reduce(applyOp, trees[trees.length - 1]));
  return trees;
}
