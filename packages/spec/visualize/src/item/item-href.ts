import { btreeModel } from "../model/model";
import { toDiagram } from "../pages/structure/diagram";
import { isSameOrInside, structureModel } from "../pages/structure/structure-model";
import { views } from "../pages/structure/views";
import { href } from "../route/route";

type Body = {
  of?: string;
  from?: string;
  to?: string;
  steps?: Record<string, unknown>;
  fields?: { name: string }[];
};

const collections = btreeModel as unknown as Record<string, Record<string, Body> | undefined>;

/** The collection and the id in a name of an item like "flows.insert". */
export function splitTarget(to: string): { kind: string; id: string } {
  const dot = to.indexOf(".");
  return dot < 0 ? { kind: to, id: "" } : { kind: to.slice(0, dot), id: to.slice(dot + 1) };
}

/** The name in a part like "steps.split", when the part is of the given field. */
const nameIn = (part: string | undefined, field: string): string | undefined =>
  part?.startsWith(`${field}.`) ? part.slice(field.length + 1) : undefined;

// What a view of the structure page draws until the reader chooses another drawing ("whole"),
// and the lines by the id of the relation, which only the drawing "part" keeps for every view
const drawings = views.map((view) => {
  const { boxes, unrelated } = toDiagram(structureModel, view, "whole");
  return {
    name: view.name,
    elements: new Set([...boxes.map((box) => box.elementId), ...unrelated]),
    relations: new Set(toDiagram(structureModel, view, "part").lines.map((line) => line.id)),
  };
});

/** The first view of the structure page that draws the element, or the nearest element around it. */
function viewOfElement(id: string): string | undefined {
  const around = Object.keys(structureModel.elements)
    .filter((other) => isSameOrInside(id, other))
    .sort((a, b) => b.length - a.length);
  for (const element of around) {
    const drawing = drawings.find(({ elements }) => elements.has(element));
    if (drawing !== undefined) return drawing.name;
  }
  return undefined;
}

const hasRules = (element: string): boolean =>
  Object.values(collections.rules ?? {}).some((rule) => rule.of === element);

const structureHref = (element: string): string | undefined => {
  const view = viewOfElement(element);
  return view === undefined ? undefined : href("structure", { view, element });
};

/** The rules of the element, or the diagram that draws the element when it has no rules. */
function elementHref(id: string): string | undefined {
  return hasRules(id) ? href("rules", { element: id }) : structureHref(id);
}

/** The diagram that draws the relation, with an end of the relation chosen so that its panel lists the relation. */
function relationHref(id: string, { from = "", to = "" }: Body): string | undefined {
  const drawing = drawings.find(({ relations }) => relations.has(id));
  if (drawing === undefined) return structureHref(from);
  const element = [from, to].find((end) => drawing.elements.has(end)) ?? from;
  return href("structure", { view: drawing.name, element });
}

/** The URL of a flow, with the step chosen when one is given. */
export const flowHref = (flow: string, step?: string): string | undefined =>
  itemHref(`flows.${flow}`, step === undefined ? undefined : `steps.${step}`);

/**
 * The URL that shows an item of the model, the same from every page.
 * `to` names the item like "flows.insert", and `part` a part of it like "steps.split".
 * Undefined when the model has no such item, or no page shows items of its collection.
 */
export function itemHref(to: string, part?: string): string | undefined {
  const { kind, id } = splitTarget(to);
  const item = collections[kind]?.[id];
  if (item === undefined) return undefined;
  switch (kind) {
    case "elements":
      return elementHref(id);
    case "relations":
      return relationHref(id, item);
    case "rules":
      return href("rules", { element: item.of, rule: id });
    case "flows": {
      const step = nameIn(part, "steps");
      return href("flows", { flow: id, step: step !== undefined && step in (item.steps ?? {}) ? step : undefined });
    }
    case "layouts": {
      const field = nameIn(part, "fields");
      return href("layouts", {
        layout: id,
        field: item.fields?.some(({ name }) => name === field) ? field : undefined,
      });
    }
    case "terms":
      return href("terms", { term: id });
    case "responsibilities":
      return href("overview", { responsibility: id });
    case "rationales":
      return href("rationales", { rationale: id });
    default:
      return undefined;
  }
}
