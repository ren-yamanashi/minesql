import type { Layout, LayoutModel } from "./layout-model";
import type { Holding, Nesting } from "./nesting";

/** How a layout hangs from the one above it: from a field, or from the layout as a whole. */
export type Edge = { field: string; via?: string } | { label: string };

export type MapNode = {
  id: string;
  depth: number;
  /** The share of the width, from 0 to 1. */
  left: number;
  width: number;
  parent?: string;
  edge?: Edge;
};

type Tree = { id: string; parent?: string; edge?: Edge; children: Tree[] };

function parentOf(id: string, nestings: Nesting[], holdings: Holding[]): Pick<Tree, "parent" | "edge"> {
  // A layout can be inside several fields. One that is the whole of a field comes before one that is a part of it
  const nesting =
    nestings.find((candidate) => candidate.child === id && candidate.part === undefined) ??
    nestings.find((candidate) => candidate.child === id);
  if (nesting !== undefined) return { parent: nesting.host, edge: { field: nesting.field, via: nesting.via } };
  const holding = holdings.find((candidate) => candidate.child === id);
  return holding === undefined ? {} : { parent: holding.host, edge: { label: holding.label } };
}

const fieldIndex = (host: Layout, edge: Edge | undefined): number => {
  if (edge === undefined || !("field" in edge)) return Number.POSITIVE_INFINITY;
  const index = host.fields.findIndex((field) => field.name === edge.field);
  return host.direction === "backward" ? -index : index;
};

// What comes before a shared base is drawn on the left of what comes after it
const sideOfBase = (layout: Layout): number => (layout.direction === "backward" ? 0 : 1);

// A leaf gets room for its fields, but its title needs some too, and many fields must not squeeze the others out
const weightOf = (tree: Tree, model: LayoutModel): number =>
  tree.children.length === 0
    ? Math.min(Math.max(model.layouts[tree.id].fields.length, 5), 11)
    : tree.children.reduce((sum, child) => sum + weightOf(child, model), 0);

/** Every layout once, under the layout it is inside of, with the fields' order kept so that the lines do not cross. */
export function mapOf(model: LayoutModel, nestings: Nesting[], holdings: Holding[]): MapNode[] {
  const trees = new Map<string, Tree>(
    Object.keys(model.layouts).map((id) => [id, { id, ...parentOf(id, nestings, holdings), children: [] }]),
  );
  for (const tree of trees.values()) {
    if (tree.parent !== undefined) trees.get(tree.parent)?.children.push(tree);
  }
  for (const [id, tree] of trees) {
    const host = model.layouts[id];
    tree.children.sort((a, b) => {
      const [left, right] = [fieldIndex(host, a.edge), fieldIndex(host, b.edge)];
      return left === right ? sideOfBase(model.layouts[a.id]) - sideOfBase(model.layouts[b.id]) : left - right;
    });
  }

  const nodes: MapNode[] = [];
  const place = (siblings: Tree[], depth: number, left: number, width: number) => {
    const total = siblings.reduce((sum, tree) => sum + weightOf(tree, model), 0);
    let at = left;
    for (const tree of siblings) {
      const share = (width * weightOf(tree, model)) / total;
      nodes.push({ id: tree.id, depth, left: at, width: share, parent: tree.parent, edge: tree.edge });
      place(tree.children, depth + 1, at, share);
      at += share;
    }
  };
  place(
    [...trees.values()].filter((tree) => tree.parent === undefined),
    0,
    0,
    1,
  );
  return nodes;
}
