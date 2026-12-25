import { lineKinds, relationKinds, type LineKindName } from "./relation-kinds";
import { isSameOrInside, type Element, type Relation, type StructureModel } from "./structure-model";
import { views, type ViewDefinition, type ViewName } from "./views";

export type BoxRole = "module" | "outside" | "element" | "attribute";

export type Box = {
  id: string;
  elementId: string;
  role: BoxRole;
  name: string;
  summary?: string;
  kinds: string[];
  attributes: string[];
  /** The boxes that have others in them are drawn as frames. */
  parent: string | null;
  opens?: ViewName;
  /** Says which relation puts the box in its frame, when the frame is not its parent in the model. */
  held?: string;
};

export type Line = { id: string; from: string; to: string; label: string; kind: LineKindName };

export type Diagram = {
  boxes: Box[];
  lines: Line[];
  /** Modules of the boundary that no relation of the model names. */
  unrelated: string[];
  /** Relations drawn without a kind, because the data of the kinds does not have them. */
  withoutKind: string[];
};

export type Entry = "part" | "whole";

export function kindOf(relationId: string): LineKindName {
  return relationKinds[relationId]?.kind ?? "unknown";
}

const openedBy = (id: string, view: ViewDefinition): ViewDefinition | undefined =>
  views.find((other) => other.scope === id && other.shows !== "neighbours" && other !== view);

function toBox(model: StructureModel, id: string, parent: string | null, view: ViewDefinition): Box {
  const element = model.elements[id];
  const opens = openedBy(id, view);
  return {
    id,
    elementId: id,
    role: roleOf(element),
    name: element.name,
    summary: element.summary,
    kinds: Object.keys(element.kinds ?? {}),
    attributes: Object.keys(element.attributes ?? {}),
    parent,
    opens: opens?.name,
  };
}

function roleOf(element: Element): BoxRole {
  if (element.boundary) return "outside";
  return element.parent === undefined ? "module" : "element";
}

function labelOf(relation: Relation, kind: LineKindName): string {
  const label = relation.label ?? lineKinds[kind].verb;
  return relation.count === undefined ? label : `${label}\n個数: ${relation.count}`;
}

const unknownIn = (relations: [string, Relation][]): string[] =>
  relations.map(([id]) => id).filter((id) => kindOf(id) === "unknown");

function toLine(id: string, relation: Relation): Line {
  const kind = kindOf(id);
  return { id, from: relation.from, to: relation.to, label: labelOf(relation, kind), kind };
}

const childrenOf = (model: StructureModel, id: string): string[] =>
  Object.keys(model.elements).filter((other) => model.elements[other].parent === id);

/** The children of an element, with what is in those that no other view opens, so that every element has a box. */
const partsOf = (model: StructureModel, id: string, view: ViewDefinition): string[] =>
  childrenOf(model, id).flatMap((child) => [
    child,
    ...(openedBy(child, view) === undefined ? partsOf(model, child, view) : []),
  ]);

function neighbours(model: StructureModel, view: ViewDefinition, entry: Entry): Diagram {
  const outside = Object.keys(model.elements).filter((id) => model.elements[id].boundary);
  const crossing = Object.entries(model.relations).filter(
    ([, relation]) => isSameOrInside(relation.from, view.scope) !== isSameOrInside(relation.to, view.scope),
  );
  const related = outside.filter((id) => crossing.some(([, relation]) => relation.from === id || relation.to === id));
  const shared = {
    unrelated: outside.filter((id) => !related.includes(id)),
    withoutKind: unknownIn(crossing),
  };
  const modules = related.map((id) => toBox(model, id, null, view));
  const scope = toBox(model, view.scope, null, view);
  if (entry === "whole")
    return { boxes: [scope, ...modules], lines: mergeLines(model, crossing, view.scope), ...shared };

  const entries = childrenOf(model, view.scope).filter((id) =>
    crossing.some(([, relation]) => isSameOrInside(relation.from, id) || isSameOrInside(relation.to, id)),
  );
  const raise = (id: string): string => entries.find((child) => isSameOrInside(id, child)) ?? id;
  const lines = crossing.map(([id, relation]) => {
    const line = toLine(id, { ...relation, from: raise(relation.from), to: raise(relation.to) });
    // The box of a child stands for what is in it, so the label names the end that the model gives
    const moved = [relation.from, relation.to].find((end) => raise(end) !== end);
    return moved === undefined ? line : { ...line, label: `${model.elements[moved].name}: ${line.label}` };
  });
  return { boxes: [scope, ...entries.map((id) => toBox(model, id, view.scope, view)), ...modules], lines, ...shared };
}

/** One line for the relations of the same kind between a module and the scope. */
function mergeLines(model: StructureModel, crossing: [string, Relation][], scope: string): Line[] {
  const merged = new Map<string, Line>();
  for (const [id, relation] of crossing) {
    const inner = isSameOrInside(relation.from, scope) ? relation.from : relation.to;
    const from = relation.from === inner ? scope : relation.from;
    const to = relation.to === inner ? scope : relation.to;
    const kind = kindOf(id);
    const label = relation.label ?? `${model.elements[inner].name}を${lineKinds[kind].verb}`;
    const key = `${from}--${to}--${kind}`;
    const known = merged.get(key);
    merged.set(key, known ? { ...known, label: `${known.label}、${label}` } : { id: key, from, to, label, kind });
  }
  return [...merged.values()];
}

function parts(model: StructureModel, view: ViewDefinition): Diagram {
  const children = partsOf(model, view.scope, view);
  const drawn = Object.entries(model.relations).filter(
    ([, relation]) => children.includes(relation.from) && children.includes(relation.to),
  );
  return {
    boxes: [
      toBox(model, view.scope, null, view),
      ...children.map((id) => toBox(model, id, model.elements[id].parent ?? null, view)),
    ],
    lines: drawn.map(([id, relation]) => toLine(id, relation)),
    unrelated: [],
    withoutKind: unknownIn(drawn),
  };
}

function contents(model: StructureModel, view: ViewDefinition): Diagram {
  const inside = Object.keys(model.elements).filter((id) => id !== view.scope && isSameOrInside(id, view.scope));
  const owned = Object.entries(model.relations).filter(
    ([id, { from, to }]) => from === view.scope && !isSameOrInside(to, view.scope) && kindOf(id) === "composition",
  );
  // The frame reads as "is a part of", which the model does not say of what the scope only holds by a relation
  const heldBox = (id: string, relation: Relation): Box => ({
    ...toBox(model, relation.to, view.scope, view),
    held: `${model.elements[view.scope].name}が${relation.label ?? lineKinds[kindOf(id)].verb} (関係)`,
  });
  const attributes = Object.entries(model.elements[view.scope].attributes ?? {}).map(
    ([name, attribute], index): Box => ({
      id: `${view.scope}.attribute${index + 1}`,
      elementId: view.scope,
      role: "attribute",
      name,
      summary: attribute.summary,
      kinds: [],
      attributes: [],
      parent: view.scope,
    }),
  );
  const boxes = [
    toBox(model, view.scope, null, view),
    ...inside.map((id) => toBox(model, id, model.elements[id].parent ?? view.scope, view)),
    ...owned.map(([id, relation]) => heldBox(id, relation)),
    ...attributes,
  ];
  // The frame of the scope already shows what it holds, so its own relations get no lines
  const drawn = Object.entries(model.relations).filter(([, { from, to }]) =>
    [from, to].every((id) => id !== view.scope && boxes.some((box) => box.id === id)),
  );
  return {
    boxes,
    lines: drawn.map(([id, relation]) => toLine(id, relation)),
    unrelated: [],
    withoutKind: unknownIn(drawn),
  };
}

/** The two ways a box is in a frame, for the legend. None unless the diagram has a box that a relation puts in a frame. */
export function frameBoxKinds(diagram: Diagram): { held: boolean; label: string; meaning: string }[] {
  if (!diagram.boxes.some((box) => box.held !== undefined)) return [];
  return [
    { held: false, label: "枠の構成要素", meaning: "実線の箱。モデルで、枠の構成要素" },
    { held: true, label: "枠が関係で持つもの", meaning: "破線の箱。枠の構成要素ではなく、箱の上の行の関係で枠が持つ" },
  ];
}

export function toDiagram(model: StructureModel, view: ViewDefinition, entry: Entry): Diagram {
  if (view.shows === "neighbours") return neighbours(model, view, entry);
  return view.shows === "parts" ? parts(model, view) : contents(model, view);
}
