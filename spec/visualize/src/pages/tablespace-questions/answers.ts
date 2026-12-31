import type { Answer } from "../questions/answer";
import { fullDisk } from "./full-disk";
import { smallTable } from "./small-table";
import { tornPage } from "./torn-page";
import { undoGrowth } from "./undo-growth";
import { leftOut, unlikeMysql } from "./unlike-mysql";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "small-table": smallTable,
  "undo-growth": undoGrowth,
  "full-disk": fullDisk,
  "torn-page": tornPage,
  "unlike-mysql": unlikeMysql,
  "left-out": leftOut,
};
