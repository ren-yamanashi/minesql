import type { Answer } from "../questions/answer";
import { commitRecord } from "./commit-record";
import { flushListOrder } from "./flush-list-order";
import { logMode } from "./log-mode";
import { spin } from "./spin/spin";
import { unlikeMysql } from "./unlike-mysql";
import { writePadding } from "./write-padding";
import { writePage } from "./write-page";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "write-page": writePage,
  "flush-list-order": flushListOrder,
  "log-mode": logMode,
  "commit-record": commitRecord,
  "spin-limit": spin,
  "write-padding": writePadding,
  "unlike-mysql": unlikeMysql,
};
