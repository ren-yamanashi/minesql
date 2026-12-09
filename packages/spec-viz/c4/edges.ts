import { displayLabel } from "../extract/labels.ts";
import type { Flowchart } from "../extract/types.ts";
import { nested } from "./elements.ts";
import type { C4Relation } from "./types.ts";

/**
 * The relations a flowchart draws between the elements its vertices and subgraphs stand for (`fqnOf`), titled by the
 * arrows' labels. C4 has no decisions: a decision's incoming arrow and each of its outgoing arrows become one relation
 * from the element before the decision to the element after it, titled by the outgoing arrow's label. The ids are
 * numbered after the `earlier` relations of the same page. An arrow from an element to itself is left out with a
 * warning.
 */
export function relations(
  flowchart: Flowchart,
  fqnOf: (id: string) => string,
  tag: string,
  earlier: C4Relation[] = [],
): C4Relation[] {
  const decisions = new Map(
    flowchart.vertices.filter((vertex) => vertex.shape === "diamond").map((vertex) => [vertex.id, vertex]),
  );
  const result: C4Relation[] = [];
  const add = (from: string, to: string, title: string | undefined) => {
    const source = fqnOf(from);
    const target = fqnOf(to);
    if (nested(source, target)) throw new Error(`a relation between ${source} and ${target}, one inside the other`);
    if (source === target) {
      console.warn(`${tag}: the relation of ${source} to itself is not drawn (LikeC4 has none): ${title ?? ""}`);
      return;
    }
    result.push({
      id: relationId(source, target, [...earlier, ...result]),
      source,
      target,
      ...(title ? { title } : {}),
      tag,
    });
  };
  for (const edge of flowchart.edges) {
    if (decisions.has(edge.from)) continue;
    const decision = decisions.get(edge.to);
    if (!decision) {
      add(edge.from, edge.to, edge.label && displayLabel(edge.label));
      continue;
    }
    for (const branch of flowchart.edges.filter((candidate) => candidate.from === decision.id)) {
      if (decisions.has(branch.to)) throw new Error(`decision ${decision.id} leads to another decision`);
      add(edge.from, branch.to, branch.label && displayLabel(branch.label));
    }
  }
  return result;
}

/**
 * `<source> -> <target>`, numbered in the flowchart's order when the page has more than one relation between the same
 * two elements (`a -> b`, `a -> b (2)`): the ids do not change when the specification rewrites the labels.
 */
export function relationId(source: string, target: string, earlier: C4Relation[]): string {
  const base = `${source} -> ${target}`;
  const count = earlier.filter((relation) => relation.source === source && relation.target === target).length;
  return count === 0 ? base : `${base} (${count + 1})`;
}
