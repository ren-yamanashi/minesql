import { BTREE, models, UNDO } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const TRANSACTION = "011_storage/009_transaction";

/** The flows of the undo log, and the one of a commit. */
export const flows = { ...models[TRANSACTION].flows, ...models[UNDO].flows } as Flows;

// The type inferred from the JSON is that of another module's rules
const rulesOf = (module: string) => models[module].rules as unknown as Record<string, RuleBody>;

/** The rules of the undo log, and of the modules that say when a transaction and an insertion use it. */
export const rules: Record<string, RuleBody> = { ...rulesOf(BTREE), ...rulesOf(TRANSACTION), ...rulesOf(UNDO) };

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
