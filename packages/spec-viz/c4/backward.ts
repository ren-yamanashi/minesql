import { distances } from "./round-trips.ts";
import type { C4Relation } from "./types.ts";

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
