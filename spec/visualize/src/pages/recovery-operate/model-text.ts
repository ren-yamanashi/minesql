import { models, RECOVERY } from "../../model/model";
import { bufferRules } from "../buffer-operate/model-text";
import type { Flows } from "../operate/model-text";
import { redoRules } from "../redo-commit-operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const UNDO = "011_storage/006_undo";

/** The flows of the crash recovery, and those of the undo log for a change of a row and a rollback. */
export const flows = { ...models[UNDO].flows, ...models[RECOVERY].flows } as Flows;

// The type inferred from the JSON is that of another module's rules
const rulesOf = (module: string) => models[module].rules as unknown as Record<string, RuleBody>;

/** The rules of the crash recovery, and of the modules whose rules the server follows before it stops. */
export const rules: Record<string, RuleBody> = {
  ...bufferRules,
  ...redoRules,
  ...rulesOf(UNDO),
  ...rulesOf(RECOVERY),
};

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
