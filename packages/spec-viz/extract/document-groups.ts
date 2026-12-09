import { readFileSync } from "node:fs";
import { join } from "node:path";
import { moduleDocuments, storageDir } from "./spec-data.ts";
import { storageParts } from "./storage.ts";
import type { ModuleSpec } from "./types.ts";

/** The documents one flow group of a module reads, in order: the storage engine's part's, or the module's. */
export interface DocumentGroup {
  /** The storage engine's part; none for another module. */
  part?: string;
  /** The documents, relative to docs/specification. */
  documents: string[];
}

/**
 * The documents of the module's flow groups: the documents of the module's directory, or of each part's directory for
 * the storage engine, then the documents of `extra` under that directory (those of the directories under it, which
 * a child page shows), each in the given order. The documents of `extra` outside the module's directory (another
 * module's, a child page shows sections of) follow in the last group. A page of a document at the root reads its
 * `documents`.
 */
export function documentGroups(specRoot: string, module: ModuleSpec, extra: string[] = []): DocumentGroup[] {
  if (module.documents) return [{ documents: module.documents }];
  const dir = module.entry.dir;
  if (!dir) return [];
  const dirs: { part?: string; dir: string }[] =
    dir === storageDir
      ? storageParts(readFileSync(join(specRoot, dir, "README.md"), "utf8")).map((part) => ({
          part: part.name,
          dir: `${dir}/${part.dir}`,
        }))
      : [{ dir }];
  const outside = outsideDocuments(extra, dir);
  return dirs.map(({ part, dir: groupDir }, index) => {
    const own = moduleDocuments(join(specRoot, groupDir)).map((file) => `${groupDir}/${file}`);
    const below = extra.filter((document) => document.startsWith(`${groupDir}/`) && !own.includes(document));
    const last = index === dirs.length - 1 ? outside : [];
    return { ...(part === undefined ? {} : { part }), documents: [...own, ...below, ...last] };
  });
}

/** Whether the document is the module's: under its directory, or one of the documents of a page at the root. */
export const isModuleDocument = (module: ModuleSpec, document: string): boolean =>
  module.entry.dir ? document.startsWith(`${module.entry.dir}/`) : (module.documents ?? []).includes(document);

/** The documents outside the directory `dir`, once each. */
export const outsideDocuments = (documents: string[], dir: string): string[] => [
  ...new Set(documents.filter((document) => !document.startsWith(`${dir}/`))),
];
