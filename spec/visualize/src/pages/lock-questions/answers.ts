import type { Answer } from "../questions/answer";
import { autoIncrement } from "./auto-increment";
import { foreignKey } from "./foreign-key";
import { implicitSecondary } from "./implicit-secondary";
import { insertIntention } from "./insert-intention";
import { intentionLock } from "./intention-lock";
import { overtake } from "./overtake";
import { resumeAfterWait } from "./resume-after-wait";
import { unlikeMysql } from "./unlike-mysql";
import { unmatchedRow } from "./unmatched-row";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "insert-intention": insertIntention,
  overtake,
  "resume-after-wait": resumeAfterWait,
  "unmatched-row": unmatchedRow,
  "implicit-secondary": implicitSecondary,
  "foreign-key": foreignKey,
  "intention-lock": intentionLock,
  "auto-increment": autoIncrement,
  "unlike-mysql": unlikeMysql,
};
