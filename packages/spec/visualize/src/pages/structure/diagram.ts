import { lineKinds, relationKinds, type LineKindName } from "./relation-kinds";
import { isSameOrInside, type Element, type Relation, type StructureModel } from "./structure-model";
import { views, type ViewDefinition, type ViewName } from "./views";

export type BoxRole = "module" | "element" | "attribute";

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
  /** Relations drawn without a kind, because the data of the kinds does not have them. */
  withoutKind: string[];
};

export function kindOf(relationId: string): LineKindName {
  return relationKinds[relationId]?.kind ?? "unknown";
}

const openedBy = (id: string, view: ViewDefinition): ViewDefinition | undefined =>
  views.find((other) => other.scope === id && other !== view);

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

export function toDiagram(model: StructureModel, view: ViewDefinition): Diagram {
  return view.shows === "parts" ? parts(model, view) : contents(model, view);
}
