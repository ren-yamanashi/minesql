import type { Answer } from "../questions/answer";
import { begin } from "./begin";
import { disconnect } from "./disconnect";
import { lockingRead } from "./locking-read";
import { startupMargin } from "./startup-margin";
import { unlikeMysql } from "./unlike-mysql";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  begin,
  "locking-read": lockingRead,
  disconnect,
  "startup-margin": startupMargin,
  "unlike-mysql": unlikeMysql,
};
