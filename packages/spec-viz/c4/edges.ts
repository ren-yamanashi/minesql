import { displayLabel } from "../extract/labels.ts";
import type { Flowchart } from "../extract/types.ts";
import { nested } from "./elements.ts";
import type { C4Relation } from "./types.ts";

/**
 * The relations a flowchart draws between the elements its vertices and subgraphs stand for (`fqnOf`).
 * C4 has no decisions: a decision's incoming arrow and each of its outgoing arrows become one relation from the
 * element before the decision to the element after it, titled by the branch's kind (`branchKind`).
 */
export function relations(flowchart: Flowchart, fqnOf: (id: string) => string, tag: string): C4Relation[] {
  const decisions = new Map(
    flowchart.vertices.filter((vertex) => vertex.shape === "diamond").map((vertex) => [vertex.id, vertex]),
  );
  const result: C4Relation[] = [];
  const add = (from: string, to: string, title: string | undefined) => {
    const source = fqnOf(from);
    const target = fqnOf(to);
    if (nested(source, target)) throw new Error(`a relation between ${source} and ${target}, one inside the other`);
    result.push({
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
      add(edge.from, branch.to, branchKind(displayLabel(decision.label), displayLabel(branch.label ?? "")));
    }
  }
  return result;
}

/**
 * The kind of statement a branch of a decision leads to, in the words of the flowchart: the note of a branch
 * (`NO (DDL)` → `DDL`), or for `YES` what the decision asks about (`SQL コマンドが DML か` → `DML`).
 */
export function branchKind(decision: string, branch: string): string {
  const note = /\((.+)\)$/.exec(branch)?.[1];
  if (note) return note;
  const asked = /が\s*(.+?)\s*か$/.exec(decision)?.[1];
  if (branch === "YES" && asked) return asked;
  throw new Error(`the branch ${branch} of the decision ${decision} names no kind`);
}
