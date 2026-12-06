import { nested } from "./elements.ts";
import type { C4Relation } from "./types.ts";

const sameOrNested = (a: string, b: string) => a === b || nested(a, b);
const outer = (a: string, b: string) => (a.length <= b.length ? a : b);

/**
 * The relations with each round trip merged into one relation drawn with arrowheads at both ends. A round trip is a
 * relation and a relation back between the same two elements, or between one of them and an element inside or around
 * it (`a -> b.c` and `b -> a`). The merged relation goes the way out from the client (`actors`): from the end the
 * relations reach first, following them from the client. It joins the outer element of each end, is titled
 * `<out> / <back>` (one of them when they are the same), and has the id `<source> <-> <target>`.
 */
export function mergeRoundTrips(relations: C4Relation[], actors: string[]): C4Relation[] {
  const pairs = relations.map((relation) =>
    relations.filter(
      (other) =>
        other !== relation &&
        sameOrNested(other.source, relation.target) &&
        sameOrNested(other.target, relation.source),
    ),
  );
  const distance = distances(relations, actors);
  const merged = new Map<C4Relation, C4Relation | undefined>();
  relations.forEach((relation, index) => {
    const back = pairs[index] ?? [];
    if (back.length > 1) throw new Error(`${relation.id} has more than one relation back`);
    const other = back[0];
    if (!other || merged.has(relation)) return;
    const [out, returning] = isOut(relation, other, distance) ? [relation, other] : [other, relation];
    merged.set(returning, undefined);
    merged.set(out, roundTrip(out, returning));
  });
  return relations.flatMap((relation) => {
    if (!merged.has(relation)) return [relation];
    const roundTripRelation = merged.get(relation);
    return roundTripRelation ? [roundTripRelation] : [];
  });
}

function roundTrip(out: C4Relation, back: C4Relation): C4Relation {
  const source = outer(out.source, back.target);
  const target = outer(out.target, back.source);
  const title = [...new Set([out.title, back.title])].filter((part) => part !== undefined).join(" / ");
  return {
    id: `${source} <-> ${target}`,
    source,
    target,
    ...(title ? { title } : {}),
    tag: out.tag,
    bidirectional: true,
  };
}

function isOut(relation: C4Relation, other: C4Relation, distance: (fqn: string) => number): boolean {
  const [from, back] = [distance(relation.source), distance(other.source)];
  if (from === back) throw new Error(`cannot tell which of ${relation.id} and ${other.id} goes out from the client`);
  return from < back;
}

/**
 * The number of relations from `actors` (the client, or the element to follow the relations from) to each element
 * (Infinity when none reaches it). A relation from an element also leaves the elements inside it, and an element is
 * reached when an element inside it is.
 */
export function distances(relations: C4Relation[], actors: string[]): (fqn: string) => number {
  const reached = new Map(actors.map((actor) => [actor, 0]));
  let frontier = actors;
  for (let step = 1; frontier.length > 0; step += 1) {
    const next = relations
      .filter((relation) => frontier.some((at) => at === relation.source || at.startsWith(`${relation.source}.`)))
      .map((relation) => relation.target)
      .filter((target) => !reached.has(target));
    for (const target of next) reached.set(target, step);
    frontier = [...new Set(next)];
  }
  return (fqn) =>
    Math.min(
      Infinity,
      ...[...reached].filter(([at]) => at === fqn || at.startsWith(`${fqn}.`)).map(([, step]) => step),
    );
}
