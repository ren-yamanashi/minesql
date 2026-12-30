import type { Answer } from "../questions/answer";
import { addColumnRebuild } from "./add-column-rebuild";
import { alterMethod } from "./alter-method";
import { bulkLoadCrash } from "./bulk-load-crash";
import { fillPage } from "./fill-page";
import { newIndexVisibility } from "./new-index-visibility";
import { rebuildWrites } from "./rebuild-writes";
import { varcharLength } from "./varchar-length";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "alter-method": alterMethod,
  "add-column-rebuild": addColumnRebuild,
  "varchar-length": varcharLength,
  "rebuild-writes": rebuildWrites,
  "new-index-visibility": newIndexVisibility,
  "bulk-load-crash": bulkLoadCrash,
  "fill-page": fillPage,
};
