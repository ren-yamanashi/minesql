import { overviewTag } from "./overview.ts";
import type { C4Model, C4Relation, C4View } from "./types.ts";

/**
 * The model with each page of `journeys` showing where its module is on the statement's way: the module's diagram also
 * draws the overview's relations the page lists (by their ids in the overview), with their ends. Throws, listing every
 * mismatch, when a page is not a module's or lists a relation the overview does not have, or one whose id the page
 * already has.
 */
export function withJourneys(model: C4Model, journeys: Record<string, string[]>): C4Model {
  const overview = new Map(
    model.relations.filter((relation) => relation.tag === overviewTag).map((relation) => [relation.id, relation]),
  );
  const errors: string[] = [];
  const added: C4Relation[] = [];
  const views = model.views.map((view): C4View => {
    const ids = journeys[view.id];
    if (ids === undefined) return view;
    if (view.of === undefined) {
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
    ];
    return { ...view, include };
  });
  if (errors.length > 0) throw new Error(`the journeys do not match the overview:\n${errors.join("\n")}`);
  return { ...model, relations: [...model.relations, ...added], views };
}
