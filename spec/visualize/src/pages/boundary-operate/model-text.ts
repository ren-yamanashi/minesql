import { BOUNDARY, models } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Lookup, Rule, RuleBody } from "../rules/model";

export const flows = models[BOUNDARY].flows as unknown as Flows;

// The type inferred from the JSON is that of another module's rules
export const rules = models[BOUNDARY].rules as unknown as Record<string, RuleBody>;

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });

const operations = rules.operations as Lookup;

/** What the table of the operations says of one, or nothing for a request that has no row in it. */
export function operationOf(name: string): { takes: string; gives: string; errors: string } | undefined {
  const row = operations.rows.find(({ key }) => key[0] === name);
  if (row === undefined) return undefined;
  const [takes, gives, errors] = row.value;
  return { takes, gives, errors };
}
