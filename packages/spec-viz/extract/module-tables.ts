import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { type ByteTable, documentTables, type UnreadTable } from "./byte-tables.ts";
import { moduleDocuments, storageDir } from "./spec-data.ts";
import { storageParts } from "./storage.ts";
import type { ModuleSpec } from "./types.ts";

/** The byte tables of a module, or of a part of the storage engine (`part`). */
export interface TableGroup {
  part?: string;
  tables: ByteTable[];
  unread: UnreadTable[];
}

/**
 * The byte tables of the module's documents (the module's directory, then its `reference/`), grouped by the storage
 * engine's parts for the storage engine. Groups without a table are left out.
 */
export function moduleTables(specRoot: string, module: ModuleSpec): TableGroup[] {
  const dir = module.entry.dir;
  if (!dir) return [];
  const groups: TableGroup[] =
    dir === storageDir
      ? storageParts(readFileSync(join(specRoot, dir, "README.md"), "utf8")).map((part) => ({
          part: part.name,
          ...directoryTables(specRoot, `${dir}/${part.dir}`),
        }))
      : [directoryTables(specRoot, dir)];
  return groups.filter((group) => group.tables.length > 0 || group.unread.length > 0);
}

/** The documents of a module's directory, then of its `reference/`, relative to docs/specification. */
export function directoryDocuments(specRoot: string, dir: string): string[] {
  const reference = join(specRoot, dir, "reference");
  return [
    ...moduleDocuments(join(specRoot, dir)).map((file) => `${dir}/${file}`),
    ...(existsSync(reference)
      ? readdirSync(reference)
          .filter((file) => file.endsWith(".md"))
          .sort()
          .map((file) => `${dir}/reference/${file}`)
      : []),
  ];
}

function directoryTables(specRoot: string, dir: string): Omit<TableGroup, "part"> {
  const documents = directoryDocuments(specRoot, dir);
  const read = documents.map((document) => documentTables(readFileSync(join(specRoot, document), "utf8"), document));
  return { tables: read.flatMap((found) => found.tables), unread: read.flatMap((found) => found.unread) };
}
