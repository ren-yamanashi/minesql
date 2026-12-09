import { posix } from "node:path";
import { moreViewId } from "../c4/module-view.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { ChildTexts, StageTexts } from "../c4/texts-yaml-parts.ts";
import type { C4Model } from "../c4/types.ts";
import { unshownDocuments } from "../extract/coverage-sections.ts";
import { isModuleDocument } from "../extract/document-groups.ts";
import type { HeadingSection } from "../extract/section-lines.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { namedSections, type Shown, shownTwice } from "./child-sections.ts";

/** A page under the module's page or under another child page: a document, sections, or byte tables of sections. */
export interface ChildPage {
  /** The module's slug (`connection`). */
  module: string;
  /** The page's texts: `<texts of the page above>/<name>` (texts/<module>/<name>.yaml, and so on down). */
  id: string;
  /** `/<id>`. */
  path: string;
  /** The texts of the page above: the module's slug or the id of another child page. */
  parent: string;
  /** The document, relative to docs/specification; none for a page of sections or of byte tables. */
  document?: string;
  /** The sections the page shows (`<document>#<heading>`), each `##` followed by its `###`. */
  sections?: string[];
  /** The sections of the page above whose byte tables the page draws in its place, each `##` with its `###`. */
  tables?: string[];
  /** The drawings of the page above the page draws in its place (see plugins/child-drawings.ts). */
  drawings?: string[];
  /** The element of the first diagram of the page above that opens the page, drawn at its top scoped to it. */
  element?: string;
  /** The stage of a flow of the page above that opens the page (see site/stages.ts). */
  stage?: StageTexts;
  title: string;
  /**
   * The drawing of the page above after which that page links to this one; none for a reference document and for the
   * page an element of the diagram of the page above or a stage of its flow opens.
   */
  after?: string;
  /** A document of a `reference/` directory, linked to at the end of the page above. */
  reference: boolean;
  /** The view drawn at the page's top: of the diagram of its parts, or of `element`; undefined when it has none. */
  view?: string;
}

/** The view of the page of an element (see withElementViews), named after the page's texts. */
export const elementViewId = (page: string): string => page.replace(/[^A-Za-z0-9_]/g, "_");

/**
 * The child pages the pages' texts name (`children`), down the pages they make, each module's in the order of its
 * documents (`documents`: every document under the module's directory, keyed by the module's slug; the sections of
 * another module's documents after them) and of the sections (`headings` gives the `##` and `###` of a document). A
 * child's document is relative to the directory of the document of the page above, the module's directory for a
 * module's page; its sections and tables are ids of sections of the specification. Throws, listing every mismatch:
 * texts of no page naming children, a document that is not one of the module's documents or a section that is not one
 * of the specification, a document or a section of one the site does not show (see unshownDocuments), a document or a
 * section two pages of any modules show, a path two pages take, tables of a
 * section the page above does not show, an element two pages under one page name, and a page that is linked to after
 * a drawing when it should not be (a reference document, the page an element or a stage opens) or is not when it
 * should. The page of a document that draws the inside of a part of the module, under the module's page, is not: the
 * element of the part opens it, and no stage can.
 */
export function childPages(
  modules: ModuleSpec[],
  texts: Record<string, PageTexts>,
  documents: Record<string, string[]>,
  headings: (document: string) => HeadingSection[] = () => [],
): ChildPage[] {
  const errors: string[] = [];
  const pages: ChildPage[] = [];
  const visited = new Set<string>();
  const visit = (module: ModuleSpec, parent: string, dir: string, shown: Set<string>) => {
    visited.add(parent);
    for (const [name, child] of Object.entries(texts[parent]?.children ?? {})) {
      const id = `${parent}/${name}`;
      const made = childPage(module, child, { id, parent, dir }, documents[module.slug] ?? [], headings);
      const error =
        "error" in made
          ? made.error
          : made.page.document !== undefined && shown.has(made.page.document)
            ? `${child.document ?? ""} is shown by another page`
            : pages.some((page) => page.id === id)
              ? `another page has the path /${id}`
              : undefined;
      if (error !== undefined || "error" in made) {
        errors.push(`${parent} children ${name}: ${error ?? ""}`);
        continue;
      }
      if (made.page.document !== undefined) shown.add(made.page.document);
      pages.push(made.page);
      visit(module, id, made.page.document === undefined ? dir : posix.dirname(made.page.document), shown);
    }
  };
  for (const module of modules) {
    const dir = module.entry.dir;
    if (dir) visit(module, module.slug, dir, new Set(module.sources.slice(0, 1)));
  }
  for (const [id, own] of Object.entries(texts)) {
    if (own.children && !visited.has(id)) errors.push(`${id} children: ${id} is not a page`);
  }
  errors.push(...sharedErrors(pages, modules), ...elementErrors(pages));
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  // A page of sections goes where its first section is among the module's documents, or after them.
  const rank = (page: ChildPage) => {
    const first = page.sections?.[0] ?? page.tables?.[0] ?? "";
    const document = page.document ?? first.slice(0, first.indexOf("#"));
    const own = documents[page.module] ?? [];
    return [
      modules.findIndex((module) => module.slug === page.module),
      own.includes(document) ? own.indexOf(document) : own.length,
      headings(document).find((heading) => heading.id === first)?.line ?? 0,
    ];
  };
  return pages.sort((a, b) => {
    const [moduleA = 0, documentA = 0, lineA = 0] = rank(a);
    const [moduleB = 0, documentB = 0, lineB = 0] = rank(b);
    return moduleA - moduleB || documentA - documentB || lineA - lineB;
  });
}

/** The page the texts of a child make, or why they cannot (see childPages). */
function childPage(
  module: ModuleSpec,
  child: ChildTexts,
  { id, parent, dir }: { id: string; parent: string; dir: string },
  documents: string[],
  headings: (document: string) => HeadingSection[],
): { page: ChildPage } | { error: string } {
  const taken = {
    ...(child.drawings === undefined ? {} : { drawings: child.drawings }),
    ...(child.stage === undefined ? {} : { stage: child.stage }),
  };
  const base = { module: module.slug, id, path: `/${id}`, parent, ...taken, title: child.title };
  const linked = child.after === undefined ? {} : { after: child.after };
  const unshown = [
    ...(child.document === undefined ? [] : [posix.normalize(posix.join(dir, child.document))]),
    ...(child.sections ?? child.tables ?? []).map((section) => section.slice(0, section.indexOf("#"))),
  ].find((document) => unshownDocuments.has(document));
  if (unshown !== undefined) return { error: `${unshown} is a document the site does not show` };
  if (child.stage !== undefined && child.after !== undefined) {
    return { error: "the stage of a flow of the page above opens the page, not a link after a drawing" };
  }
  const opener = child.element ?? child.stage;
  if (child.document === undefined) {
    const named = namedSections(child.sections ?? child.tables ?? [], headings);
    if (named.errors.length > 0) return { error: named.errors.join(", ") };
    const parts = (module.moreFlowcharts ?? []).flatMap((more, index) =>
      more.part === undefined && named.sections.includes(`${more.document ?? ""}#構成要素`) ? [index] : [],
    );
    const [part] = parts;
    const view =
      child.element !== undefined ? elementViewId(id) : part === undefined ? undefined : moreViewId(module.slug, part);
    const error =
      child.element !== undefined && part !== undefined
        ? "the page draws both the element and the diagram of its document's parts"
        : child.element !== undefined && child.after !== undefined
          ? "the element of the diagram of the page above opens the page, not a link after a drawing"
          : opener === undefined && child.after === undefined
            ? "after is missing"
            : undefined;
    if (error) return { error };
    const shown = child.sections === undefined ? { tables: named.sections } : { sections: named.sections };
    const element = child.element === undefined ? {} : { element: child.element };
    return { page: { ...base, ...shown, ...element, ...linked, reference: false, ...(view ? { view } : {}) } };
  }
  const document = posix.normalize(posix.join(dir, child.document));
  const reference = child.document.split("/")[0] === "reference";
  const index = (module.moreFlowcharts ?? []).findIndex((more) => more.document === document);
  // The element of the part on the module's diagram opens the page of the inside of the part.
  const opened = parent === module.slug && module.moreFlowcharts?.[index]?.part !== undefined;
  const way = child.stage === undefined ? "after a drawing" : "from a stage";
  const error = !documents.includes(document)
    ? `${child.document} is not a document of the module`
    : reference && (child.after ?? opener) !== undefined
      ? `a reference document is linked to at the end of the page above, not ${way}`
      : opened && (child.after ?? opener) !== undefined
        ? `the element of the part on the module's diagram opens the page, not a link ${way}`
        : !reference && !opened && opener === undefined && child.after === undefined
          ? "after is missing"
          : undefined;
  if (error) return { error };
  const view = index === -1 ? {} : { view: moreViewId(module.slug, index) };
  return { page: { ...base, document, ...linked, reference, ...view } };
}

/**
 * The sections two pages of any modules show, and the byte tables of a section the page above does not show (a
 * module's page shows the sections of its documents no child page shows).
 */
function sharedErrors(pages: ChildPage[], modules: ModuleSpec[]): string[] {
  const shown = pages.flatMap((page): Shown[] =>
    page.document !== undefined
      ? [{ page: page.id, document: page.document }]
      : page.sections
        ? [{ page: page.id, sections: page.sections }]
        : [],
  );
  const twice = shownTwice(shown).map(({ page, section }) => `${page} sections: ${section} is shown by another page`);
  const showsIn = (one: Shown, section: string) =>
    "document" in one ? section.startsWith(`${one.document}#`) : one.sections.includes(section);
  const shows = (page: string, section: string) => {
    const above = shown.find((one) => one.page === page);
    if (above) return showsIn(above, section);
    const module = modules.find((one) => one.slug === page);
    const own = module !== undefined && isModuleDocument(module, section.slice(0, section.indexOf("#")));
    return own && !shown.some((one) => showsIn(one, section));
  };
  return [
    ...twice,
    ...pages.flatMap((page) =>
      (page.tables ?? [])
        .filter((section) => !shows(page.parent, section))
        .map((section) => `${page.id} tables: ${section} is not a section the page above shows`),
    ),
  ];
}

/** The pages whose element another page under the same page names first: only one page can open from its box. */
function elementErrors(pages: ChildPage[]): string[] {
  const opened = new Set<string>();
  return pages.flatMap(({ id, parent, element }) => {
    if (element === undefined) return [];
    const key = `${parent} ${element}`;
    const twice = opened.has(key);
    opened.add(key);
    return twice ? [`${id} element: ${element} opens another page`] : [];
  });
}

/** The model with the view of each child page's document drawn with the child page's texts. */
export function withChildViews(model: C4Model, children: ChildPage[]): C4Model {
  return {
    ...model,
    views: model.views.map((view) => {
      const child = children.find((candidate) => candidate.view === view.id);
      return child ? { ...view, page: child.id } : view;
    }),
  };
}
