import { models, TABLESPACE } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const model = models[TABLESPACE];

export const flows = model.flows as Flows;

// The type inferred from the JSON is that of another module's rules
export const rules = model.rules as unknown as Record<string, RuleBody>;

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
