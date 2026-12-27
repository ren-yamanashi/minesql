import { btreeModel } from "../../../model/model";

type Property = { summary?: string; note?: string; values?: string[]; when?: string };

type Element = {
  name: string;
  parent?: string;
  boundary: boolean;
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
  item: string;
  name: string;
  hint?: string;
  rows: Row[];
  look: "element" | "kind" | "outside" | "frame";
  /** The frame that the box is in. */
  frame?: string;
};
export type Line = {
  id: string;
  item?: string;
  kind: RelationKind | "inherits";
  from: string;
  to: string;
  label?: string;
  count?: string;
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

/** The class diagram of a module: its elements and their kinds as boxes in a frame, and the other modules outside it. */
export function graphOf({ elements, relations }: ClassModel): Graph {
  const all = Object.entries(elements);
  const isFrame = (id: string) => !elements[id].boundary && elements[id].parent === undefined;
  const frameOf = (id: string): string | undefined => {
    const { parent } = elements[id];
    return parent === undefined || isFrame(parent) ? parent : frameOf(parent);
  };

  const boxes = all.flatMap(([id, element]): Box[] => {
    const item = `elements.${id}`;
    const frame = frameOf(id);
    const look = isFrame(id) ? "frame" : element.boundary ? "outside" : "element";
    const kinds = Object.entries(element.kinds ?? {}).map(([name, kind]): Box => ({
      id: kindId(id, name),
      item,
      name,
      hint: hintOf(kind),
      rows: [],
      look: "kind",
      frame,
    }));
    return [{ id, item, name: element.name, hint: element.summary, rows: rowsOf(element), look, frame }, ...kinds];
  });

  const inherited = all.flatMap(([id, { kinds }]) =>
    Object.keys(kinds ?? {}).map((name): Line => ({
      id: `inherits ${kindId(id, name)}`,
      kind: "inherits",
      from: kindId(id, name),
      to: id,
    })),
  );
  // What is right in the frame needs no line to it
  const parts = all.flatMap(([id, { parent }]): Line[] =>
    parent === undefined || isFrame(parent) ? [] : [{ id: `part ${id}`, kind: "composes", from: parent, to: id }],
  );
  const related = Object.entries(relations).map(([id, { kind, from, to, label, count }]): Line => ({
    id,
    item: `relations.${id}`,
    kind,
    from,
    to,
    label,
    count: count === undefined ? undefined : String(count),
  }));
  return { boxes, lines: [...inherited, ...parts, ...related] };
}
