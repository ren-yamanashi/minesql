import type { Answer } from "../questions/answer";
import { bulkLoadCrash } from "./bulk-load-crash";
import { fillPage } from "./fill-page";
import { newIndexVisibility } from "./new-index-visibility";
import { rebuildWrites } from "./rebuild-writes";
import { unlikeMysql } from "./unlike-mysql";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "rebuild-writes": rebuildWrites,
  "new-index-visibility": newIndexVisibility,
  "bulk-load-crash": bulkLoadCrash,
  "fill-page": fillPage,
  "unlike-mysql": unlikeMysql,
};
