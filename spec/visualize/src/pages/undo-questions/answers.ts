import type { Answer } from "../questions/answer";
import { keptLog } from "./kept-log";
import { secondaryRollback } from "./secondary-rollback";
import { unlikeMysql } from "./unlike-mysql";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "kept-log": keptLog,
  "secondary-rollback": secondaryRollback,
  "unlike-mysql": unlikeMysql,
};
