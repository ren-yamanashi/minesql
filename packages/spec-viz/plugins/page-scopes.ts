import { readdirSync } from "node:fs";
import { join } from "node:path";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import { moduleDocuments } from "../extract/spec-data.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";

/**
 * A page of a module: its texts' id, which of the module's documents it shows, and the documents of the module's child
 * pages, read besides the module's own documents (see documentGroups).
 */
export interface PageScope {
  id: string;
  module: ModuleSpec;
  shows: (document: string) => boolean;
  children: string[];
  /** The drawings, tables and models the parts of a relation's texts draw, which the page draws no other way. */
  held?: ReadonlySet<string>;
}

/**
 * The documents under each module's directory (relative to docs/specification), keyed by the module's slug: those of
 * the directory in its order, then those of each directory under it by the directory's name, down the directories. A
 * page of a document at the root has its `documents`.
 */
export function moduleDocumentPaths(specRoot: string, modules: ModuleSpec[]): Record<string, string[]> {
  return Object.fromEntries(
    modules.map((module) => [
      module.slug,
      module.documents ?? (module.entry.dir ? treeDocuments(specRoot, module.entry.dir) : []),
    ]),
  );
}

function treeDocuments(specRoot: string, dir: string): string[] {
  const below = readdirSync(join(specRoot, dir), { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name)
    .sort();
  return [
    ...moduleDocuments(join(specRoot, dir)).map((file) => `${dir}/${file}`),
    ...below.flatMap((name) => treeDocuments(specRoot, `${dir}/${name}`)),
  ];
}

/** The module's page, which shows the documents its child pages do not, then each of its child pages. */
export function pageScopes(modules: ModuleSpec[], children: ChildPage[]): PageScope[] {
  return modules.flatMap((module) => {
    const own = children.filter((child) => child.module === module.slug);
    const documents = own.map((child) => child.document);
    return [
      { id: module.slug, module, shows: (document: string) => !documents.includes(document), children: documents },
      ...own.map((child) => ({
        id: child.id,
        module,
        shows: (document: string) => document === child.document,
        children: documents,
      })),
    ];
  });
}

/** The document of an id `<document>#<rest>`. */
export const documentOf = (id: string): string => id.slice(0, id.indexOf("#"));

/**
 * The byte tables of the documents the page shows, without those of `held` (the tables the parts of a relation's
 * texts draw) and the groups left with none.
 */
export function scopedTables(
  groups: TableGroup[],
  shows: PageScope["shows"],
  held: ReadonlySet<string> = new Set(),
): TableGroup[] {
  const of = <T extends { id: string }>(found: T[]) =>
    found.filter((table) => shows(documentOf(table.id)) && !held.has(table.id));
  return groups
    .map((group) => ({ ...group, tables: of(group.tables), unread: of(group.unread) }))
    .filter((group) => group.tables.length > 0 || group.unread.length > 0);
}

/**
 * The diagrams of the documents the page shows, without those of `held` (the diagrams the parts of a relation's texts
 * draw) and the groups left with none.
 */
export function scopedFlows(
  groups: FlowGroup[],
  shows: PageScope["shows"],
  held: ReadonlySet<string> = new Set(),
): FlowGroup[] {
  const of = <T extends { id: string }>(found: T[]) =>
    found.filter((drawing) => shows(documentOf(drawing.id)) && !held.has(drawing.id));
  return groups
    .map((group) => ({
      ...group,
      flows: of(group.flows),
      unread: of(group.unread),
      sequences: of(group.sequences),
      unreadSequences: of(group.unreadSequences),
      states: of(group.states),
      unreadStates: of(group.unreadStates),
    }))
    .filter((group) =>
      [group.flows, group.unread, group.sequences, group.unreadSequences, group.states, group.unreadStates].some(
        (found) => found.length > 0,
      ),
    );
}
