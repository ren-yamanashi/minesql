import { readdirSync } from "node:fs";
import { join } from "node:path";
import { isModuleDocument } from "../extract/document-groups.ts";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import { moduleDocuments } from "../extract/spec-data.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";
import { childDocuments } from "../site/child-sections.ts";

/**
 * Where a model of models/ goes: the model (its file under models/) and its module, the section it is placed at (the
 * first of its `from`), whether it is a byte table, and the sections of the byte tables of the specification a band of
 * it draws.
 */
export interface ModelPlace {
  model: string;
  module: string;
  section: string;
  byteTable: boolean;
  tableSections: string[];
}

/** The kinds of the diagrams of the specification, as the keys of the texts that title them. */
export type DiagramKind = "flows" | "sequences" | "states";

/**
 * A page of a module: its texts' id, which sections of the specification it shows, which diagrams, byte tables and
 * models it draws, and the documents it reads besides the module's own (`children`, see documentGroups): those of the
 * module's child pages, and those of its sections outside the module. A section is the id of a heading under the
 * document's title (`##`, `###` and deeper), or `<document>#` for the text above the first.
 */
export interface PageScope {
  id: string;
  module: ModuleSpec;
  /** Whether the page shows a section of the document, or draws from one (a page of byte tables). */
  shows: (document: string) => boolean;
  /** Whether the page shows the section: the drawings in it are the page's. */
  owns: (section: string) => boolean;
  /**
   * Whether the page's coverage may name the section: a page of sections names its own sections, a page of byte
   * tables none, and any other page those no page of sections shows (it may name a section of another document, such
   * as the README of its directory or the section of the main flow it takes from a page below).
   */
  covers: (section: string) => boolean;
  /** Whether the page draws from the section: those it shows, or those of its byte tables (a page of `tables`). */
  drawsFrom: (section: string) => boolean;
  /**
   * Whether the page draws the diagram of the specification with the id in the section, of the kind (the key of the
   * texts that titles it: a flowchart and a sequence diagram of one section can have one id); by the diagram's document
   * when the section is not given.
   */
  draws: (drawing: string, section?: string, kind?: DiagramKind) => boolean;
  /** Whether the page draws a byte table of the specification in the section. */
  drawsTable: (section: string) => boolean;
  /** Whether a page of byte tables right below the page draws the byte tables of the section in its place. */
  movesTable: (section: string) => boolean;
  /** Whether the page draws the model of models/. */
  drawsModel: (place: ModelPlace) => boolean;
  /** Whether the page groups its drawings by the storage engine's parts: a child page shows the document of one. */
  parts: boolean;
  children: string[];
  /** The drawings, tables and models the parts of a relation's texts draw, which the page draws no other way. */
  held?: ReadonlySet<string>;
  /** The classDiagrams of the specification the parts of a relation's texts draw on the page, by their ids. */
  relationClasses?: string[];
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

/**
 * The module's page, which shows the sections of the module's documents no page shows, then each of its child pages:
 * one of a document shows the document's sections, one of `sections` its sections (of any module's documents), one of
 * `tables` none, drawing the byte tables of its sections (and the byte tables of models/ placed in them, and the bands
 * made of them) in place of the page above, and one of drawings alone none. A page draws the diagrams in the sections
 * it shows, and its main flows (`mainFlows`, keyed by the page's texts) that are diagrams of a page below it, which that
 * page does not draw; the models of its module, and those of any module placed in a section of another module's
 * document it shows. It reads the documents of the module's child pages, and the documents outside the module its own
 * sections are in.
 */
export function pageScopes(
  modules: ModuleSpec[],
  children: ChildPage[],
  mainFlows: Record<string, readonly string[]> = {},
): PageScope[] {
  // A section a page of sections names is that page's, whichever module's document it is in.
  const named = new Set(children.flatMap((child) => child.sections ?? []));
  return modules.flatMap((module) => {
    const own = children.filter((child) => child.module === module.slug);
    const pages = [modulePage(module, own, named), ...own.map(childPage)];
    const outside = (document: string) => !isModuleDocument(module, document);
    // Whether a page draws a diagram of the specification, before a page above takes it as its main flow.
    const holds = (page: OwnPage, drawing: string, section: string | undefined) =>
      !page.tables && (section === undefined ? page.shows(documentOf(drawing)) : page.owns(section));
    const takenBy = (drawing: string, section: string | undefined) =>
      pages.find(
        (above) =>
          (mainFlows[above.id] ?? []).includes(drawing) &&
          pages.some((below) => below.id.startsWith(`${above.id}/`) && holds(below, drawing, section)),
      );
    const moved = new Set(own.flatMap((child) => child.tables ?? []));
    const documents = own.flatMap(childDocuments);
    return pages.map((page): PageScope => {
      const { id, owns, tables } = page;
      const away = new Set(own.flatMap((child) => (child.parent === id ? (child.tables ?? []) : [])));
      const child = own.find((one) => one.id === id);
      // A page of drawings alone, like a page of byte tables, names no section in its coverage.
      const listed = child && child.document === undefined && !tables ? (child.sections ?? []) : undefined;
      const foreign = (section: string) =>
        outside(documentOf(section)) && [...(listed ?? []), ...(tables ?? [])].includes(section);
      const read = documents.filter(
        (document) => !outside(document) || (child && childDocuments(child).includes(document)),
      );
      return {
        id,
        module,
        shows: (document) =>
          tables ? tables.some((section) => documentOf(section) === document) : page.shows(document),
        owns: (section) => !tables && owns(section),
        covers: (section) => !tables && (listed ? listed.includes(section) : !named.has(section)),
        drawsFrom: (section) => (tables ? tables.includes(section) : owns(section)),
        draws: (drawing, section) => {
          const taker = takenBy(drawing, section);
          return taker ? taker.id === id : holds(page, drawing, section);
        },
        drawsTable: (section) => (tables ? tables.includes(section) : owns(section) && !away.has(section)),
        movesTable: (section) => away.has(section),
        drawsModel: ({ module: of, section, byteTable, tableSections }) =>
          (of === module.slug || foreign(section)) &&
          (tables
            ? (byteTable && tables.includes(section)) || tableSections.some((one) => tables.includes(one))
            : owns(section) && !(byteTable && away.has(section)) && !tableSections.some((one) => moved.has(one))),
        parts: id === module.slug,
        children: [...new Set(read)],
      };
    });
  });
}

/** What a page shows of the module's documents, before what it draws (see pageScopes). */
interface OwnPage {
  id: string;
  /** Whether the page shows a section of the document. */
  shows: (document: string) => boolean;
  owns: (section: string) => boolean;
  /** The sections of the byte tables of a page of `tables`, which shows none. */
  tables?: string[];
}

/**
 * The module's page: the sections of the module's documents but those its child pages show (`children`) and those
 * pages of sections name (`named`).
 */
function modulePage(module: ModuleSpec, children: ChildPage[], named: ReadonlySet<string>): OwnPage {
  const whole = children.flatMap((child) => (child.document === undefined ? [] : [child.document]));
  const shows = (document: string) => isModuleDocument(module, document) && !whole.includes(document);
  return { id: module.slug, shows, owns: (section) => shows(documentOf(section)) && !named.has(section) };
}

function childPage(child: ChildPage): OwnPage {
  const { id, document, sections, tables } = child;
  if (document !== undefined)
    return { id, shows: (shown) => shown === document, owns: (s) => documentOf(s) === document };
  const listed = sections ?? [];
  return {
    id,
    shows: (shown) => listed.some((section) => documentOf(section) === shown),
    owns: (section) => listed.includes(section),
    ...(tables ? { tables } : {}),
  };
}

/** The scope without the diagrams of the specification no page draws (`leftOut`, each as `<kind> <id>`). */
export const withoutDiagrams = (scope: PageScope, leftOut: ReadonlySet<string>): PageScope => ({
  ...scope,
  draws: (drawing, section, kind) => !leftOut.has(`${kind} ${drawing}`) && scope.draws(drawing, section, kind),
});

/** The groups without the storage engine's parts they are of, for a page that does not group by them. */
export const withoutParts = <T extends { part?: string }>(groups: T[]): T[] =>
  groups.map(({ part: _part, ...group }) => group as T);

/** The document of an id `<document>#<rest>`. */
export const documentOf = (id: string): string => id.slice(0, id.indexOf("#"));

/**
 * The byte tables the page draws (`draws`, by the table's id), without those of `held` (the tables the parts of a
 * relation's texts draw) and the groups left with none.
 */
export function scopedTables(
  groups: TableGroup[],
  draws: (table: string) => boolean,
  held: ReadonlySet<string> = new Set(),
): TableGroup[] {
  const of = <T extends { id: string }>(found: T[]) => found.filter((table) => draws(table.id) && !held.has(table.id));
  return groups
    .map((group) => ({ ...group, tables: of(group.tables), unread: of(group.unread) }))
    .filter((group) => group.tables.length > 0 || group.unread.length > 0);
}

/**
 * The diagrams the page draws (`draws`, by the diagram's id and section), without those of `held` (the diagrams the
 * parts of a relation's texts draw) and the groups left with none.
 */
export function scopedFlows(
  groups: FlowGroup[],
  draws: PageScope["draws"],
  held: ReadonlySet<string> = new Set(),
): FlowGroup[] {
  const of = <T extends { id: string; section?: string }>(found: T[], kind: DiagramKind) =>
    found.filter((drawing) => draws(drawing.id, drawing.section, kind) && !held.has(drawing.id));
  return groups
    .map((group) => ({
      ...group,
      flows: of(group.flows, "flows"),
      unread: of(group.unread, "flows"),
      sequences: of(group.sequences, "sequences"),
      unreadSequences: of(group.unreadSequences, "sequences"),
      states: of(group.states, "states"),
      unreadStates: of(group.unreadStates, "states"),
    }))
    .filter((group) =>
      [group.flows, group.unread, group.sequences, group.unreadSequences, group.states, group.unreadStates].some(
        (found) => found.length > 0,
      ),
    );
}
