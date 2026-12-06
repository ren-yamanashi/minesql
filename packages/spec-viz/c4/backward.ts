import { entryOf } from "./orient.ts";
import { overviewViewId } from "./overview.ts";
import { distances } from "./round-trips.ts";
import type { C4Model, C4Relation } from "./types.ts";

/**
 * The ids of the relations that close a cycle back toward the client (`actors`): following the relations from the
 * target reaches the source, and the target is fewer relations away from the client than the source (see distances).
 * Laying them out backward leaves the other relations of the cycle pointing away from the client.
 */
export function backwardRelations(relations: C4Relation[], actors: string[]): Set<string> {
  const fromClient = distances(relations, actors);
  return new Set(
    relations
      .filter((relation) => distances(relations, [relation.target])(relation.source) < Infinity)
      .filter((relation) => fromClient(relation.target) < fromClient(relation.source))
      .map((relation) => relation.id),
  );
}

/**
 * The model with the relations of each module's view that return into a part of the view's entry (see entryOf) laid
 * out backward, so that the entry stays above the rest of the view. A relation from an element the entry itself
 * relates to stays as it is: written in the entry's direction, LikeC4 would draw it in place of the entry's relation.
 */
export function withReturnsToEntry(model: C4Model): C4Model {
  const returning = new Set(
    model.views.flatMap((view) => {
      const entry = view.id === overviewViewId ? undefined : entryOf(model, view);
      if (entry === undefined) return [];
      const relations = model.relations.filter((relation) => relation.tag === view.tag);
      const fromEntry = new Set(relations.filter((relation) => relation.source === entry).map(({ target }) => target));
      return relations.filter(
        (relation) =>
          relation.target.startsWith(`${entry}.`) &&
          !relation.source.startsWith(`${entry}.`) &&
          !fromEntry.has(relation.source),
      );
    }),
  );
  return {
    ...model,
    relations: model.relations.map((relation) =>
      returning.has(relation) ? { ...relation, laidOutBackward: true as const } : relation,
    ),
  };
}
