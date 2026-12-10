import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import type { List, RootContent } from "mdast";
import { oneStarting } from "./first-words.ts";
import { itemText, parseMarkdown } from "./markdown.ts";
import type { ModelDiagram } from "./models.ts";
import { documentSections } from "./spec-sections.ts";

/** A section the site has to show: a `##` or `###` heading of a document with the text under it. */
export interface CoverageSection {
  /** `<document>#<heading>`, as documentSections gives it. */
  id: string;
  document: string;
  title: string;
  depth: number;
  /** The line of the heading in its document. */
  line: number;
  /**
   * The nodes under the heading up to its next `##` or `###`: a `####` subsection, its heading included, is a part of
   * its section.
   */
  nodes: RootContent[];
}

/**
 * The titles of the sections the site does not show: the lists of the sources the specification cites, which a reader
 * of MineSQL's specification does not need.
 */
export const unshownSectionTitles: ReadonlySet<string> = new Set(["参考資料"]);

/**
 * The title of the section of a README the site does not show: the list of the documents of its directory, which a
 * reader reads through the documents it links to.
 */
const unshownReadmeSectionTitle = "仕様";

/** Whether the site does not show the section of the document with the title (with its subsections). */
export function isUnshownSection(document: string, title: string): boolean {
  if (unshownSectionTitles.has(title)) return true;
  const isReadme = document === "README.md" || document.endsWith("/README.md");
  return isReadme && title === unshownReadmeSectionTitle;
}

/**
 * The `##` and `###` sections of a document that have text of their own, and the ids of those that are headings only
 * (a `##` whose text is all in its `###` subsections). The title (`#`), the text above the first `##` and the sections
 * the site does not show (`isUnshownSection`, with their `####` subsections) are not sections.
 */
export function coverageSections(
  markdown: string,
  document: string,
): { sections: CoverageSection[]; headingOnly: string[] } {
  const root = parseMarkdown(markdown);
  const all = documentSections(root, document);
  const headings = root.children.filter((node) => node.type === "heading");
  const lines = headings.map((node) => node.position?.start.line ?? 0);
  const shown = new Map<string, CoverageSection>();
  const owner = new Map<string, string>();
  all.forEach((section, index) => {
    if (section.depth === 2 || section.depth === 3) {
      if (isUnshownSection(document, section.title)) return;
      const line = lines[index] ?? 0;
      shown.set(section.id, { id: section.id, document, title: section.title, depth: section.depth, line, nodes: [] });
      owner.set(section.id, section.id);
    } else if (section.depth > 3 && section.parent) {
      const at = owner.get(section.parent);
      if (at) owner.set(section.id, at);
      const heading = headings[index];
      if (at && heading) shown.get(at)?.nodes.push(heading);
    }
    const at = owner.get(section.id);
    if (at) shown.get(at)?.nodes.push(...section.own);
  });
  const sections = [...shown.values()];
  return {
    sections: sections.filter((section) => section.nodes.length > 0),
    headingOnly: sections.filter((section) => section.nodes.length === 0).map((section) => section.id),
  };
}

/** The sections of every document of the specification, keyed by the document. */
export type SpecSections = Map<string, { sections: CoverageSection[]; headingOnly: string[] }>;

export function specSections(specRoot: string): SpecSections {
  return new Map(
    specDocuments(specRoot).map((document) => [
      document,
      coverageSections(readFileSync(join(specRoot, document), "utf8"), document),
    ]),
  );
}

/**
 * The documents under the specification's root that the site does not show, which a reader of MineSQL's specification
 * does not need: the terms the specification is written in, the record of why it is what it is, and the reference
 * documents of a module whose details of MySQL's implementation answer no question of the module's pages (with the
 * README that lists them).
 */
export const unshownDocuments: ReadonlySet<string> = new Set([
  "glossary.md",
  "ideology.md",
  "001_protocol/reference/README.md",
  "002_connection/reference/README.md",
  "002_connection/reference/authentication_spec.md",
  "002_connection/reference/connection_handler_spec.md",
  "003_dispatcher/reference/README.md",
  "003_dispatcher/reference/command_dispatcher_spec.md",
  "004_session/reference/README.md",
  "004_session/reference/internal_session_spec.md",
  "005_parser/reference/README.md",
  "006_dictionary/reference/README.md",
  "006_dictionary/reference/data_dictionary_spec.md",
  "007_acl/reference/README.md",
  "007_acl/reference/acl_spec.md",
  "008_prepare/reference/README.md",
  "008_prepare/reference/prepare_spec.md",
  "008_prepare/reference/type_rules_spec.md",
  "009_optimizer/reference/optimizer_spec.md",
  "010_executor/reference/executor_spec.md",
  "011_storage/001_boundary/reference/README.md",
  "011_storage/001_boundary/reference/storage_boundary_spec.md",
  "011_storage/002_page/reference/tablespace_page_spec.md",
  "011_storage/003_buffer/reference/buffer_pool_spec.md",
  "011_storage/004_btree/reference/btree_spec.md",
  "011_storage/005_redo/reference/redo_log_spec.md",
  "011_storage/006_undo/reference/undo_log_spec.md",
  "011_storage/007_lock/reference/lock_spec.md",
  "011_storage/008_transaction/reference/transaction_spec.md",
  "011_storage/009_ddl/reference/ddl_spec.md",
  "011_storage/010_recovery/reference/recovery_spec.md",
  "errors/reference/errors_spec.md",
]);

/**
 * The sections of the documents the site does not show that the models name in `unshownFrom` (see ModelDiagram), by
 * the document, and why a model cannot name one: the document has no section of the heading with a text of its own.
 */
export function unshownSections(
  specRoot: string,
  models: Pick<ModelDiagram, "id" | "unshownFrom">[],
): { sections: SpecSections; errors: string[] } {
  const ids = models.flatMap((model) => model.unshownFrom ?? []);
  const documents = [...new Set(ids.map((id) => id.split("#")[0] ?? ""))];
  const sections: SpecSections = new Map(
    documents
      .filter((document) => existsSync(join(specRoot, document)))
      .map((document) => [document, coverageSections(readFileSync(join(specRoot, document), "utf8"), document)]),
  );
  const found = (id: string) => sections.get(id.split("#")[0] ?? "")?.sections.some((section) => section.id === id);
  const errors = models.flatMap((model) =>
    (model.unshownFrom ?? [])
      .filter((id) => !found(id))
      .map((id) => `models/${model.id}: ${id} is not a section of the specification with a text of its own`),
  );
  return { sections, errors };
}

/**
 * The Markdown documents under the specification's root that the site shows, relative to the root, in the order of
 * their paths.
 */
export function specDocuments(specRoot: string, dir = ""): string[] {
  return readdirSync(join(specRoot, dir), { withFileTypes: true })
    .flatMap((entry) => {
      const path = dir ? `${dir}/${entry.name}` : entry.name;
      if (entry.isDirectory()) return specDocuments(specRoot, path);
      return entry.name.endsWith(".md") && !unshownDocuments.has(path) ? [path] : [];
    })
    .sort();
}

/**
 * The group a document is counted in: the module's directory (`002_connection`), a part of the storage engine
 * (`011_storage/004_btree`), or the document itself at the root (`glossary.md`).
 */
export function documentGroup(document: string): string {
  const [first = document, second, third] = document.split("/");
  if (second === undefined) return first;
  return first === "011_storage" && third !== undefined ? `${first}/${second}` : first;
}

/** The text of every item of the bullet and numbered lists among the nodes, nested items included, in the order written. */
export function sectionItems(nodes: RootContent[]): string[] {
  const visit = (list: List): string[] =>
    list.children.flatMap((item) => [
      itemText(item),
      ...item.children.flatMap((child) => (child.type === "list" ? visit(child) : [])),
    ]);
  return nodes.flatMap((node) => (node.type === "list" ? visit(node) : []));
}

/**
 * The one item among `items` that starts with `words` (the n-th of them for `<words> @<n>`, see first-words.ts);
 * undefined when none does or more than one does, so that a choice of an item by its first words breaks when the
 * specification adds an item starting with the same words.
 */
export function itemStartingWith(items: string[], words: string): string | undefined {
  return oneStarting(items, words, (item) => item, false);
}
