import { models, MVCC, UNDO } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const TRANSACTION = "011_storage/009_transaction";

/** The flows of MVCC, and those of a change, a rollback and a commit. */
export const flows = { ...models[TRANSACTION].flows, ...models[UNDO].flows, ...models[MVCC].flows } as Flows;

// The type inferred from the JSON is that of another module's rules
const rulesOf = (module: string) => models[module].rules as unknown as Record<string, RuleBody>;

/** The rules of MVCC, and of the modules that say how a transaction changes rows. Two rules are in both, as the same. */
export const rules: Record<string, RuleBody> = { ...rulesOf(TRANSACTION), ...rulesOf(UNDO), ...rulesOf(MVCC) };

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
