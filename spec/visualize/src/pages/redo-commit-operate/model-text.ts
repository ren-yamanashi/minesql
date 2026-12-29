import { models, REDO } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const model = models[REDO];

export const redoFlows = model.flows as Flows;

// The type inferred from the JSON is that of another module's rules
export const redoRules = model.rules as unknown as Record<string, RuleBody>;

export const ruleOf = (id: string): Rule | undefined =>
  redoRules[id] === undefined ? undefined : { ...redoRules[id], id };
