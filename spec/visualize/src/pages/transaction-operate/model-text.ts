import { models, TRANSACTION } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

export const flows = models[TRANSACTION].flows as unknown as Flows;

// The type inferred from the JSON is that of another module's rules
export const rules = models[TRANSACTION].rules as unknown as Record<string, RuleBody>;

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
