import { DDL, models, RECOVERY } from "../../model/model";
import type { Flows } from "../operate/model-text";
import type { Rule, RuleBody } from "../rules/model";

const recovery = models[RECOVERY];

/** The flows of the DDL, and that of the startup, which replays the DDL log. */
export const flows = {
  ...models[DDL].flows,
  startup: (recovery.flows as unknown as Flows).startup,
} as unknown as Flows;

// The type inferred from the JSON is that of another module's rules
const rulesOf = (module: string) => models[module].rules as unknown as Record<string, RuleBody>;

/** The rules of the DDL, and those of the crash recovery on when to replay the DDL log. */
export const rules: Record<string, RuleBody> = {
  ...rulesOf(DDL),
  "replay-ddl-first": rulesOf(RECOVERY)["replay-ddl-first"],
  "rollback-dictionary-first": rulesOf(RECOVERY)["rollback-dictionary-first"],
};

export const ruleOf = (id: string): Rule | undefined => (rules[id] === undefined ? undefined : { ...rules[id], id });
