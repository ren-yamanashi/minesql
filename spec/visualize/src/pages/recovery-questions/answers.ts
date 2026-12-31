import type { Answer } from "../questions/answer";
import { autoIncrement } from "./auto-increment";
import { checkpointField } from "./checkpoint-field";
import { fileOperations } from "./file-operations";
import { forceLevel } from "./force-level";
import { hashLimit } from "./hash-limit";
import { missingTablespace } from "./missing-tablespace";
import { readOnly } from "./read-only";
import { redoEnd } from "./redo-end";
import { unlikeMysql } from "./unlike-mysql";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "force-level": forceLevel,
  "read-only": readOnly,
  "checkpoint-field": checkpointField,
  "redo-end": redoEnd,
  "hash-limit": hashLimit,
  "file-operations": fileOperations,
  "missing-tablespace": missingTablespace,
  "auto-increment": autoIncrement,
  "unlike-mysql": unlikeMysql,
};
