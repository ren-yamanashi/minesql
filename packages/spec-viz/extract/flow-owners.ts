import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { FlowOwner } from "./faded-boxes.ts";
import { storageDir } from "./spec-data.ts";
import { storageParts } from "./storage.ts";
import type { ModuleSpec } from "./types.ts";

/**
 * What the page draws its flowcharts as (see faded-boxes.ts): the page's module, its parts (the storage engine's, each
 * named by its directory without its number, `storage/btree`), and the part whose page, or a page below it, `page` is.
 */
export function flowOwner(specRoot: string, module: ModuleSpec, page: string): FlowOwner {
  const parts =
    module.entry.dir === storageDir && !module.documents
      ? storageParts(readFileSync(join(specRoot, storageDir, "README.md"), "utf8")).map(
          (part) => `${module.slug}/${part.dir.replace(/^\d+_/, "")}`,
        )
      : [];
  const part = parts.find((one) => page === one || page.startsWith(`${one}/`));
  return { module: module.slug, ...(part === undefined ? {} : { part }), parts };
}
