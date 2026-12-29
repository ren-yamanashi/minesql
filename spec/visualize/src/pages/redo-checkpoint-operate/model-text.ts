import { bufferFlows, bufferRules } from "../buffer-operate/model-text";
import { redoFlows, redoRules } from "../redo-commit-operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

/** The flows and the rules of the redo log and of the buffer pool, whose page cleaner makes the checkpoint advance. */
export const flows = { ...bufferFlows, ...redoFlows };

export const rules: Record<string, RuleBody> = {
  ...bufferRules,
  ...redoRules,
};

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
