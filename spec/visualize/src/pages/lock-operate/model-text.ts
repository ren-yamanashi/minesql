import { LOCK, models } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

export const flows = models[LOCK].flows as unknown as Flows;

// The type inferred from the JSON is that of another module's rules
export const rules = models[LOCK].rules as unknown as Record<string, RuleBody>;

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
