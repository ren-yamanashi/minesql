import { fadedColorName, fadedHex, neutralColor } from "./colors.ts";
import { relationId } from "./edges.ts";
import type { LiftTexts } from "./texts-yaml-diagrams.ts";
import type { C4Model, C4Relation, C4View, ViewInclude } from "./types.ts";

/**
 * The model with the lines each page's views lift (`lifts`, keyed by the page, then by the view): a view draws the
 * relations an element listed for it has, in the diagrams of the insides of the parts of the page's module (the views
 * of the page scoped to an element of it), with an element inside a part or the part itself, as relations with the
 * part, from or to the element drawn in the listed element's place, faded. The relations of one element drawn and one
 * part in one direction are one relation, titled by their titles in order, a line each. A part the view does not draw
 * yet is drawn with the line. Throws, listing every mismatch: a view that is not one of the page's, an element drawn in
 * the place of a listed one that the model does not have, and a listed element without a relation with a part.
 */
export function withLifts(model: C4Model, lifts: Record<string, Record<string, LiftTexts>>): C4Model {
  const errors: string[] = [];
  const colors = { ...model.colors };
  const relations: C4Relation[] = [];
  const pageOf = (view: C4View) => view.page ?? view.id;
  const views = model.views.map((view) => {
    const lifted = lifts[pageOf(view)]?.[view.id];
    if (!lifted) return view;
    const where = `${pageOf(view)} lifts ${view.id}`;
    const module = model.views.find((first) => first.id === pageOf(view))?.of;
    const insides = model.views.filter(
      (inside) => pageOf(inside) === pageOf(view) && inside !== view && inside.of && inside.of !== module,
    );
    const found = liftedRelations(model, insides, lifted);
    errors.push(
      ...Object.entries(lifted)
        .filter(([, drawn]) => !model.elements.some((element) => element.fqn === drawn))
        .map(([listed, drawn]) => `${where}: ${drawn}, drawn in the place of ${listed}, is not an element`),
      ...Object.keys(lifted)
        .filter((listed) => !found.listed.has(listed))
        .map((listed) => `${where}: ${listed} has no line with a part in the diagrams of the parts' insides`),
    );
    const earlier = model.relations.filter((relation) => relation.tag === view.tag);
    const own: C4Relation[] = [];
    for (const { source, target, titles } of found.lines) {
      const title = titles.join("\n");
      own.push({
        id: relationId(source, target, [...earlier, ...own]),
        source,
        target,
        ...(title ? { title } : {}),
        tag: view.tag,
      });
    }
    relations.push(...own);
    const include = [...view.include];
    const entryOf = (fqn: string): ViewInclude =>
      [view, ...model.views].flatMap((other) => other.include).find((entry) => entry.fqn === fqn) ?? { fqn };
    for (const part of found.parts) {
      if (!include.some((entry) => entry.fqn === part)) include.push(entryOf(part));
    }
    for (const drawn of new Set(Object.values(lifted))) {
      const base = model.elements.find((element) => element.fqn === drawn)?.color;
      const faded = fadedColorName(base);
      colors[faded] ??= fadedHex((base && model.colors[base]) ?? neutralColor);
      const {
        faded: _faded,
        size: _size,
        ...entry
      } = insides.flatMap((inside) => inside.include).find((candidate) => candidate.fqn === drawn) ?? { fqn: drawn };
      const at = include.findIndex((candidate) => candidate.fqn === drawn);
      if (at === -1) include.push({ ...entry, faded });
      else include[at] = { ...(include[at] as ViewInclude), faded };
    }
    return { ...view, include };
  });
  const unknown = Object.entries(lifts).flatMap(([page, byView]) =>
    Object.keys(byView)
      .filter((id) => !model.views.some((view) => view.id === id && pageOf(view) === page))
      .map((id) => `${page} lifts: ${id} is not a view of the page`),
  );
  errors.push(...unknown);
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return { ...model, colors, relations: [...model.relations, ...relations], views };
}

interface LiftedLine {
  source: string;
  target: string;
  titles: string[];
}

/**
 * The lines the listed elements (`lifted`) have with the parts whose insides the views `insides` draw (by their `of`),
 * one for each element drawn, part and direction, in the order of the insides and of their relations; the parts they
 * join, and the listed elements that have one.
 */
function liftedRelations(
  model: C4Model,
  insides: C4View[],
  lifted: LiftTexts,
): { lines: LiftedLine[]; parts: string[]; listed: Set<string> } {
  const lines: LiftedLine[] = [];
  const listed = new Set<string>();
  for (const inside of insides) {
    const part = inside.of ?? "";
    const within = (fqn: string) => fqn === part || fqn.startsWith(`${part}.`);
    for (const relation of model.relations.filter((one) => one.tag === inside.tag)) {
      const from = lifted[relation.source] !== undefined && within(relation.target);
      const to = lifted[relation.target] !== undefined && within(relation.source);
      if (!from && !to) continue;
      listed.add(from ? relation.source : relation.target);
      const source = from ? (lifted[relation.source] as string) : part;
      const target = from ? part : (lifted[relation.target] as string);
      const line = lines.find((one) => one.source === source && one.target === target);
      const title = relation.title ?? "";
      if (!line) lines.push({ source, target, titles: title ? [title] : [] });
      else if (title && !line.titles.includes(title)) line.titles.push(title);
    }
  }
  const parts = [...new Set(lines.flatMap((line) => [line.source, line.target]))].filter((fqn) =>
    insides.some((inside) => inside.of === fqn),
  );
  return { lines, parts, listed };
}
