import type { C4Model } from "../c4/types.ts";
import { type JoinModel, parseJoinModel } from "../extract/join-model.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { PageFlowGroup } from "./flows.ts";
import type { PageTree, PageTreeNode } from "./trees.ts";

/** An item of a drawing that a join lights: a table's row (its index), a box's or a node's id, or an element's fqn. */
export interface JoinItem {
  key: string;
  /** What the item says (Markdown; a box's label as mermaid writes it). */
  label: string;
}

/** The kinds of drawings whose items light, and `overview`: the overview drawn with the table whose rows light it. */
export type JoinTarget = "table" | "flowchart" | "tree" | "overview";

/** A join of models/ as the page uses it (see extract/join-model.ts). */
export interface PageJoin {
  id: string;
  from: string;
  to: string;
  target: JoinTarget;
  /** The title of `to`; empty for the overview. */
  title: string;
  /** The LikeC4 view of the overview, for a join that lights it. */
  view?: string;
  /** The items of `to` each item of `from` lights, keyed by the item of `from` (a row's index, a node's id). */
  lights: Record<string, JoinItem[]>;
}

/** The drawings of a page whose items a join may name, with the overview's elements. */
export interface JoinDrawings {
  tables: { id: string; title: string; header: string[]; rows: string[][] }[];
  flows: { id: string; title: string; vertices: { id: string; label: string }[] }[];
  trees: { id: string; title: string; nodes: { id: string; label: string }[] }[];
  /** The LikeC4 view of the overview and the elements it draws. */
  overview: { view: string; elements: { fqn: string; title: string }[] };
}

/**
 * The drawings of the page a join may name: the tables the reader picks a row of and the flowcharts of `groups`, the
 * trees, and the elements the overview (the view `overview` of `model`) draws, by their titles there.
 */
export function joinDrawings(
  groups: PageFlowGroup[],
  trees: PageTree[],
  model: C4Model,
  overview: string,
): JoinDrawings {
  const titles = new Map(model.elements.map((element) => [element.fqn, element.title]));
  const view = model.views.find((candidate) => candidate.id === overview);
  const nodes = (found: PageTreeNode[]): { id: string; label: string }[] =>
    found.flatMap((node) => [{ id: node.id, label: node.lines.join(" ") }, ...nodes(node.children)]);
  return {
    tables: groups
      .flatMap((group) => group.choices ?? [])
      .map(({ id, title, header, rows }) => ({ id, title, header, rows: rows.map((row) => row.cells) })),
    flows: groups.flatMap((group) => group.flows).map(({ id, title, vertices }) => ({ id, title, vertices })),
    trees: trees.map((tree) => ({ id: tree.id, title: tree.title, nodes: nodes(tree.roots) })),
    overview: {
      view: overview,
      elements: (view?.include ?? []).map((entry) => ({
        fqn: entry.fqn,
        title: entry.title ?? titles.get(entry.fqn) ?? entry.fqn,
      })),
    },
  };
}

/** The separator of the names in a cell of the column `by` names. */
const separator = "、";

/**
 * The module's joins of models/ (`kind: joins`) as the page uses them. Lists every mismatch: a section the page's
 * documents (`sections`) do not have, a drawing `from` or `to` that the page does not draw or that cannot join that way,
 * a name that names no one item, and a column `by` that the table does not have.
 */
export function pageJoins(
  models: ModelDiagram[],
  drawings: JoinDrawings,
  sections: string[],
  where: string,
): { joins: PageJoin[]; errors: string[] } {
  const errors: string[] = [];
  const joins = models
    .filter((model) => model.kind === "joins")
    .flatMap((model) => {
      const at = `${where} joins ${model.id}`;
      const missing = model.from.filter((id) => !sections.includes(id));
      if (missing.length > 0) return fail(errors, ...missing.map((id) => `${at}: ${id} is not a section of the page`));
      try {
        const read = pageJoin(model.id, parseJoinModel(model.source, `models/${model.id}`), drawings);
        return "errors" in read ? fail(errors, ...read.errors.map((error) => `${at}: ${error}`)) : [read];
      } catch (error) {
        return fail(errors, error instanceof Error ? error.message : String(error));
      }
    });
  return { joins, errors };
}

/** The items of a drawing and how a name names one of them. */
interface Items {
  title: string;
  items: (JoinItem & { names: (name: string) => boolean })[];
}

function pageJoin(id: string, model: JoinModel, drawings: JoinDrawings): PageJoin | { errors: string[] } {
  const source = drawingItems(drawings, model.from);
  const target = drawingItems(drawings, model.to);
  if (!source || source.kind === "flowchart" || source.kind === "overview") {
    return { errors: [`from: ${model.from} is not a table or a tree the page draws`] };
  }
  if (!target) return { errors: [`to: ${model.to} is not a drawing the page draws`] };
  if (target.kind === "overview" && source.kind !== "table") {
    return { errors: ["to: the overview is drawn with a table the reader picks a row of"] };
  }
  const errors: string[] = [];
  const one = (items: Items, name: string, what: string) => {
    const found = items.items.filter((item) => item.names(name));
    if (found.length !== 1) errors.push(`${what}: ${name} names ${found.length} items of ${items.title || "it"}`);
    return found.length === 1 ? found : [];
  };
  const named = (names: string[]) =>
    names.flatMap((name) => one(target, name, "to")).map(({ key, label }) => ({ key, label }));
  const lights: Record<string, JoinItem[]> = {};
  if (model.by !== undefined) {
    const table = drawings.tables.find((candidate) => candidate.id === model.from);
    const column = table?.header.indexOf(model.by) ?? -1;
    if (!table || column === -1) return { errors: [`by: ${model.from} has no column ${model.by}`] };
    table.rows.forEach((cells, row) => {
      lights[String(row)] = named((cells[column] ?? "").split(separator).map((name) => name.trim()));
    });
  } else {
    for (const [name, names] of Object.entries(model.items ?? {})) {
      for (const item of one(source, name, "from")) lights[item.key] = named(names);
    }
  }
  if (errors.length > 0) return { errors };
  const view = target.kind === "overview" ? { view: drawings.overview.view } : {};
  return { id, from: model.from, to: model.to, target: target.kind, title: target.title, ...view, lights };
}

/** The items of the drawing `id` names, and its kind; undefined when the page does not draw it. */
function drawingItems(drawings: JoinDrawings, id: string): (Items & { kind: JoinTarget }) | undefined {
  if (id === "overview") {
    const items = drawings.overview.elements.map(({ fqn, title }) => ({
      key: fqn,
      label: title,
      names: (name: string) => name === title,
    }));
    return { kind: "overview", title: "", items };
  }
  const table = drawings.tables.find((candidate) => candidate.id === id);
  if (table) {
    const items = table.rows.map((cells, row) => {
      const first = cells[0] ?? "";
      return { key: String(row), label: first, names: (name: string) => first.startsWith(name) };
    });
    return { kind: "table", title: table.title, items };
  }
  const flow = drawings.flows.find((candidate) => candidate.id === id);
  if (flow) {
    const items = flow.vertices.map(({ id: key, label }) => ({ key, label, names: (name: string) => name === key }));
    return { kind: "flowchart", title: flow.title, items };
  }
  const tree = drawings.trees.find((candidate) => candidate.id === id);
  if (!tree) return undefined;
  const items = tree.nodes.map(({ id: key, label }) => ({ key, label, names: (name: string) => name === key }));
  return { kind: "tree", title: tree.title, items };
}

function fail(errors: string[], ...found: string[]): never[] {
  errors.push(...found);
  return [];
}
