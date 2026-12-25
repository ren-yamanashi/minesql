import { btreeModel } from "../model/model";

type Relation = { from: string; to: string; label?: string };

const relations = btreeModel.relations as Record<string, Relation | undefined>;
const elements = btreeModel.elements as Record<string, { name: string } | undefined>;

const nameOf = (element: string): string => elements[element]?.name ?? element;

/** A relation in words: the names of its two ends, and its label when it has one. */
export function relationText(id: string): string {
  const relation = relations[id];
  if (relation === undefined) throw new Error(`unknown relation: ${id}`);
  const ends = `${nameOf(relation.from)} → ${nameOf(relation.to)}`;
  return relation.label === undefined || relation.label === "" ? ends : `${ends}: ${relation.label}`;
}
