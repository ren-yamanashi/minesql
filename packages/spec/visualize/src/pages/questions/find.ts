import { elementName, type Rule, rules } from "../rules/model";
import { rulesOf } from "./answer";
import { answers } from "./answers";
import { type Question, questions } from "./scenes";

const plain = (text: string): string => text.normalize("NFKC").toLowerCase();

/** Fields whose values are names inside the model, which no page shows. */
const INNER_FIELDS = ["kind", "part", "action", "op", "hitPolicy", "byteOrder", "rounding"];

function textsIn(value: unknown): string[] {
  if (typeof value === "string" || typeof value === "number") return [String(value)];
  if (typeof value !== "object" || value === null) return [];
  return Object.entries(value).flatMap(([field, inner]) => {
    // The answers of a decision table are in arrays, unlike the condition of a case
    const isInner = INNER_FIELDS.includes(field) || (field === "when" && Array.isArray(inner));
    return isInner ? [] : textsIn(inner);
  });
}

const textOf = ({ id: _id, of, shape: _shape, source: _source, refs: _refs, links: _links, ...said }: Rule): string =>
  plain([elementName(of), ...textsIn(said)].join("\n"));

const textByRule = new Map(rules.map((rule) => [rule, textOf(rule)]));

export type Found = { rule: Rule; questions: Question[] };

/** The rules that say every word of the query anywhere, each with the questions whose answers use it. */
export function findRules(query: string): Found[] {
  const words = plain(query).split(/\s+/).filter(Boolean);
  if (words.length === 0) return [];
  return rules
    .filter((rule) => words.every((word) => textByRule.get(rule)?.includes(word)))
    .map((rule) => ({ rule, questions: questions.filter(({ id }) => rulesOf(answers[id]).includes(rule.id)) }));
}
