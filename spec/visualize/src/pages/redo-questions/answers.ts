import type { Answer } from "../questions/answer";
import { commitRecord } from "./commit-record";
import { flushListOrder } from "./flush-list-order";
import { writePadding } from "./write-padding";
import { writePage } from "./write-page";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "write-page": writePage,
  "flush-list-order": flushListOrder,
  "commit-record": commitRecord,
  "write-padding": writePadding,
};
