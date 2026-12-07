import { fadedColorName, fadedHex, neutralColor } from "./colors.ts";
import { overviewTag } from "./overview.ts";
import type { C4Model, C4Relation, C4View, ViewInclude } from "./types.ts";

/**
 * The model with each page of `journeys` showing where its module is on the statement's way: the module's diagram also
 * draws the overview's relations the page lists (by their ids in the overview), and the module's diagrams (the first
 * one and those drawn below it) draw every element outside the module faded. Throws, listing every mismatch, when a
 * page is not a module's or lists a relation the overview does not have, or one whose id the page already has.
 */
export function withJourneys(model: C4Model, journeys: Record<string, string[]>): C4Model {
  const overview = new Map(
    model.relations.filter((relation) => relation.tag === overviewTag).map((relation) => [relation.id, relation]),
  );
  const elements = new Map(model.elements.map((element) => [element.fqn, element]));
  const errors: string[] = [];
  const added: C4Relation[] = [];
  const colors = { ...model.colors };
  const fade = (entry: ViewInclude, own: string): ViewInclude => {
    if (entry.fqn === own || entry.fqn.startsWith(`${own}.`)) return entry;
    const base = elements.get(entry.fqn)?.color;
    const faded = fadedColorName(base);
    colors[faded] ??= fadedHex((base && model.colors[base]) ?? neutralColor);
    return { ...entry, faded };
  };
  const owners = new Map(model.views.flatMap((view) => (journeys[view.id] && view.of ? [[view.id, view.of]] : [])));
  const views = model.views.map((view): C4View => {
    const ids = journeys[view.id];
    const owner = view.page === undefined ? undefined : owners.get(view.page);
    if (ids === undefined && owner !== undefined) {
      return { ...view, include: view.include.map((entry) => fade(entry, owner)) };
    }
    if (ids === undefined) return view;
    const own = view.of;
    if (own === undefined) {
      errors.push(`${view.id} journey: the page is not a module's`);
      return view;
    }
    const pageIds = new Set(model.relations.filter((relation) => relation.tag === view.tag).map(({ id }) => id));
    const relations = ids.flatMap((id) => {
      const relation = overview.get(id);
      if (!relation) errors.push(`${view.id} journey: ${id} is not a relation of the overview`);
      if (pageIds.has(id)) errors.push(`${view.id} journey: the page already has a relation ${id}`);
      if (!relation || pageIds.has(id)) return [];
      const { color: _color, ...copied } = relation;
      return [{ ...copied, tag: view.tag }];
    });
    added.push(...relations);
    const included = new Set(view.include.map((entry) => entry.fqn));
    const ends = relations.flatMap((relation) => [relation.source, relation.target]);
    const include = [
      ...view.include,
      ...[...new Set(ends)].filter((fqn) => !included.has(fqn)).map((fqn) => ({ fqn })),
    ].map((entry) => fade(entry, own));
    return { ...view, include };
  });
  if (errors.length > 0) throw new Error(`the journeys do not match the overview:\n${errors.join("\n")}`);
  return { ...model, colors, relations: [...model.relations, ...added], views };
}
