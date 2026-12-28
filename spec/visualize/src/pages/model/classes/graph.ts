import { btreeModel } from "../../../model/model";

type Property = { summary?: string; note?: string; values?: string[]; when?: string };

type Element = {
  name: string;
  parent?: string;
  boundary: boolean;
  role?: "operation";
  summary?: string;
  kinds?: Record<string, Property>;
  attributes?: Record<string, Property>;
};

type RelationKind = "composes" | "aggregates" | "references" | "uses";

type Relation = { kind: RelationKind; from: string; to: string; label?: string; count?: number | string };

export type ClassModel = { elements: Record<string, Element>; relations: Record<string, Relation> };

/** `item` is the item of the model that the box or the line stands for, like "elements.btree.node". */
export type Row = { text: string; hint?: string };
export type Box = {
  id: string;
  item?: string;
  name: string;
  hint?: string;
  rows: Row[];
  look: "element" | "kind" | "outside" | "frame" | "group";
  /** The frame or the group that the box is in. */
  frame?: string;
  /** The names of what a diagram of its own shows inside. */
  inside: string[];
};
export type Line = {
  id: string;
  item?: string;
  kind: RelationKind | "inherits";
  from: string;
  to: string;
  /** One for each relation that the line stands for. */
  labels: string[];
};
export type Graph = { boxes: Box[]; lines: Line[] };

export const classModel = btreeModel as unknown as ClassModel;

const kindId = (element: string, kind: string): string => `${element}#${kind}`;

function hintOf({ note, summary, when }: Property): string | undefined {
  const said = [note, summary, when === undefined ? undefined : `あるとき: ${when}`].filter((one) => one !== undefined);
  return said.length === 0 ? undefined : said.join("。");
}

const rowsOf = ({ attributes }: Element): Row[] =>
  Object.entries(attributes ?? {}).map(([name, property]) => ({
    text: property.values === undefined ? name : `${name}: ${property.values.join(" | ")}`,
    hint: hintOf(property),
  }));

/** Whether other boxes are drawn in the box. */
export const isFrameLike = ({ look }: Box): boolean => look === "frame" || look === "group";

/** The elements around the element, from the outermost to itself. */
function pathOf({ elements }: ClassModel, id: string): string[] {
  const { parent } = elements[id];
  return parent === undefined ? [id] : [...pathOf({ elements, relations: {} }, parent), id];
}

export const childrenOf = ({ elements }: ClassModel, frame: string | undefined): string[] =>
  Object.keys(elements).filter((id) => elements[id].parent === frame);

/** What stands for the element in the diagram of the frame, or undefined when the frame itself is inside the element. */
function standIn(model: ClassModel, id: string, frame: string | undefined): string | undefined {
  if (id === frame) return id;
  const around = frame === undefined ? [] : pathOf(model, frame);
  return pathOf(model, id).find((one, at) => one !== around[at]);
}

const labelOf = ({ label, count }: Relation): string =>
  [label, count === undefined ? undefined : `[${count}]`].filter((one) => one !== undefined).join(" ");

/** The relations of what is in the frame, with those between the same two boxes as one line. */
function linesOf(model: ClassModel, frame: string | undefined): Line[] {
  const isInside = (id: string) => model.elements[id].parent === frame;
  const lines = new Map<string, Line>();
  for (const [id, relation] of Object.entries(model.relations)) {
    const { kind } = relation;
    const [from, to] = [relation.from, relation.to].map((end) => standIn(model, end, frame));
    if (from === undefined || to === undefined || ![from, to].some((end) => end === frame || isInside(end))) continue;
    // A relation of an element with itself is drawn where the element is a box, and one inside a box in the diagram of the box
    if (from === to && (from === frame || relation.from !== from || relation.to !== to)) continue;
    // The frame around it already tells that the element is a part
    if (from === frame && isInside(to) && kind === "composes") continue;
    // Seen from inside, the frame at the other end is another one of its kind, like the child of a node
    const end = (one: string, other: string) => (one === frame && isInside(other) ? otherOf(one) : one);
    const ends = { from: end(from, to), to: end(to, from) };
    const key = `${kind} ${ends.from} ${ends.to}`;
    const same = lines.get(key);
    const labels = [...(same?.labels ?? []), labelOf(relation)].filter((label) => label !== "");
    lines.set(key, { id: key, item: same === undefined ? `relations.${id}` : undefined, kind, ...ends, labels });
  }
  return [...lines.values()];
}

const OTHER = "other ";
const otherOf = (id: string): string => `${OTHER}${id}`;

/** The class diagram of the inside of the frame with what it is related to, or of the module and all that is around it. */
export function graphOf(model: ClassModel, frame?: string): Graph {
  const { elements } = model;
  const related = linesOf(model, frame);
  const children = childrenOf(model, frame);
  const group = `${frame} operation`;
  const isGrouped = (id: string) => elements[id].role !== undefined && elements[frame ?? id].role === undefined;

  const boxOf = (id: string, look: Box["look"], around?: string): Box => {
    const element = elements[id.replace(OTHER, "")];
    const rows = look === "element" ? rowsOf(element) : [];
    return {
      id,
      item: `elements.${id.replace(OTHER, "")}`,
      name: element.name,
      hint: element.summary,
      rows,
      look,
      frame: around,
      inside: [],
    };
  };
  const inside = children.flatMap((id): Box[] => {
    const around = isGrouped(id) ? group : frame;
    const look = elements[id].boundary ? "outside" : "element";
    const kinds = Object.entries(elements[id].kinds ?? {}).map(([name, kind]): Box => {
      return {
        id: kindId(id, name),
        item: `elements.${id}`,
        name,
        hint: hintOf(kind),
        rows: [],
        look: "kind",
        frame: around,
        inside: [],
      };
    });
    return [
      { ...boxOf(id, look, around), inside: childrenOf(model, id).map((child) => elements[child].name) },
      ...kinds,
    ];
  });
  const frames: Box[] = frame === undefined ? [] : [boxOf(frame, "frame")];
  if (children.some(isGrouped))
    frames.push({ id: group, name: "操作で使うもの", rows: [], look: "group", frame, inside: [] });
  const known = new Set([...frames, ...inside].map(({ id }) => id));
  const outside = [...new Set(related.flatMap(({ from, to }) => [from, to]))].filter((id) => !known.has(id));

  const inherited = children.flatMap((id) =>
    Object.keys(elements[id].kinds ?? {}).map((name): Line => {
      return { id: `inherits ${kindId(id, name)}`, kind: "inherits", from: kindId(id, name), to: id, labels: [] };
    }),
  );
  return {
    boxes: [...frames, ...inside, ...outside.map((id) => boxOf(id, "outside"))],
    lines: [...inherited, ...related],
  };
}
