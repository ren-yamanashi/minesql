import { entries, isRecord, text, textMapping } from "./yaml-values.ts";

/**
 * What a module's page adds to its diagram of the parts from the text of the specification: each element a box of the
 * diagram, keyed by its id as a vertex's, with the name the specification gives it, and each relation an arrow between
 * two boxes of the diagram (by their ids) with its label; each with the section of the specification that says it.
 */
export interface AdditionTexts {
  elements: Record<string, { name: string; from: string }>;
  relations: { source: string; target: string; label: string; from: string }[];
}

/**
 * The elements of the diagrams of the parts' insides whose lines with a part a view draws to the part's box: each
 * keyed by its fqn, with the element the view draws in its place (the element itself, or another one that stands for
 * it).
 */
export type LiftTexts = Record<string, string>;

export function additionTexts(value: unknown, where: string): AdditionTexts {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknown = Object.keys(value).filter((key) => key !== "elements" && key !== "relations");
  if (unknown.length > 0) throw new Error(`${where}: unknown keys ${unknown.join(", ")}`);
  const relations = value["relations"] ?? [];
  if (!Array.isArray(relations)) throw new Error(`${where} relations: not a list`);
  return {
    elements: entries(value["elements"] ?? {}, `${where} elements`, ["name", "from"], (entry, at) => ({
      name: text(entry["name"], `${at} name`),
      from: text(entry["from"], `${at} from`),
    })),
    relations: relations.map((relation, index) => {
      const at = `${where} relations ${index}`;
      if (!isRecord(relation)) throw new Error(`${at}: not a mapping`);
      const keys = ["source", "target", "label", "from"];
      const others = Object.keys(relation).filter((key) => !keys.includes(key));
      if (others.length > 0) throw new Error(`${at}: unknown keys ${others.join(", ")}`);
      const [source, target, label, from] = keys.map((key) => text(relation[key], `${at} ${key}`));
      return { source: source ?? "", target: target ?? "", label: label ?? "", from: from ?? "" };
    }),
  };
}

/**
 * Reads the lifts of each view (keyed by the view's id): a list of the fqns of elements, or of mappings of one fqn to
 * the fqn of the element drawn in its place.
 */
export function liftTexts(value: unknown, where: string): Record<string, LiftTexts> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([view, list]) => {
      const at = `${where} ${view}`;
      if (!Array.isArray(list)) throw new Error(`${at}: not a list`);
      const lifted = list.map((item, index): [string, string] => {
        if (typeof item === "string") return [item, item];
        const pairs = Object.entries(textMapping(item, `${at} ${index}`));
        const [pair] = pairs;
        if (!pair || pairs.length !== 1) throw new Error(`${at} ${index}: not an fqn or a mapping of one fqn`);
        return pair;
      });
      const twice = lifted.filter(([fqn], index) => lifted.findIndex(([other]) => other === fqn) !== index);
      if (twice.length > 0) throw new Error(`${at}: ${twice.map(([fqn]) => fqn).join(", ")} lifted twice`);
      return [view, Object.fromEntries(lifted)];
    }),
  );
}
