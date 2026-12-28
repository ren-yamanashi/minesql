import { BUFFER, models } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const model = models[BUFFER];

export const bufferFlows = model.flows as Flows;

// The type inferred from the JSON is that of another module's rules
export const bufferRules = model.rules as unknown as Record<string, RuleBody>;

export const ruleOf = (id: string): Rule | undefined =>
  bufferRules[id] === undefined ? undefined : { ...bufferRules[id], id };
