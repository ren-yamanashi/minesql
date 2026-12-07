import { posix } from "node:path";
import { moreViewId } from "../c4/module-view.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { C4Model } from "../c4/types.ts";
import type { ModuleSpec } from "../extract/types.ts";

/** A document shown on a page of its own, under the module's page or under another child page. */
export interface ChildPage {
  /** The module's slug (`connection`). */
  module: string;
  /** The page's texts: `<texts of the page above>/<name>` (texts/<module>/<name>.yaml, and so on down). */
  id: string;
  /** `/<id>`. */
  path: string;
  /** The texts of the page above: the module's slug or the id of another child page. */
  parent: string;
  /** The document, relative to docs/specification. */
  document: string;
  title: string;
  /**
   * The drawing of the page above after which that page links to this one; none for a reference document and for the
   * page an element of the module's diagram opens.
   */
  after?: string;
  /** A document of a `reference/` directory, linked to at the end of the page above. */
  reference: boolean;
  /** The view of the diagram of the document's parts; undefined when the document has none. */
  view?: string;
}

/**
 * The child pages the pages' texts name (`children`), down the pages they make, each module's in the order of its
 * documents (`documents`: every document under the module's directory, keyed by the module's slug). A child's document
 * is relative to the directory of the document of the page above, the module's directory for a module's page. Throws,
 * listing every mismatch: texts of no page naming children, a document that is not one of the module's documents, a
 * document two pages show, a path two pages take, and a reference document with a drawing to be linked to after, or
 * another document without one. The page of a document that draws the inside of a part of the module, under the
 * module's page, has none: the element of the part on the module's diagram opens it.
 */
export function childPages(
  modules: ModuleSpec[],
  texts: Record<string, PageTexts>,
  documents: Record<string, string[]>,
): ChildPage[] {
  const errors: string[] = [];
  const pages: ChildPage[] = [];
  const visited = new Set<string>();
  const visit = (module: ModuleSpec, parent: string, dir: string, shown: Set<string>) => {
    visited.add(parent);
    for (const [name, child] of Object.entries(texts[parent]?.children ?? {})) {
      const where = `${parent} children ${name}`;
      const document = posix.normalize(posix.join(dir, child.document));
      const id = `${parent}/${name}`;
      const reference = child.document.split("/")[0] === "reference";
      const index = (module.moreFlowcharts ?? []).findIndex((more) => more.document === document);
      // The element of the part on the module's diagram opens the page of the inside of the part.
      const opened = parent === module.slug && module.moreFlowcharts?.[index]?.part !== undefined;
      const error = !(documents[module.slug] ?? []).includes(document)
        ? `${child.document} is not a document of the module`
        : shown.has(document)
          ? `${child.document} is shown by another page`
          : pages.some((page) => page.id === id)
            ? `another page has the path /${id}`
            : reference && child.after !== undefined
              ? "a reference document is linked to at the end of the page above, not after a drawing"
              : opened && child.after !== undefined
                ? "the element of the part on the module's diagram opens the page, not a link after a drawing"
                : !reference && !opened && child.after === undefined
                  ? "after is missing"
                  : undefined;
      if (error) {
        errors.push(`${where}: ${error}`);
        continue;
      }
      shown.add(document);
      pages.push({
        module: module.slug,
        id,
        path: `/${id}`,
        parent,
        document,
        title: child.title,
        ...(child.after === undefined ? {} : { after: child.after }),
        reference,
        ...(index === -1 ? {} : { view: moreViewId(module.slug, index) }),
      });
      visit(module, id, posix.dirname(document), shown);
    }
  };
  for (const module of modules) {
    const dir = module.entry.dir;
    if (dir) visit(module, module.slug, dir, new Set(module.sources.slice(0, 1)));
  }
  for (const [id, own] of Object.entries(texts)) {
    if (own.children && !visited.has(id)) errors.push(`${id} children: ${id} is not a page`);
  }
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  const rank = (page: ChildPage) => [
    modules.findIndex((module) => module.slug === page.module),
    (documents[page.module] ?? []).indexOf(page.document),
  ];
  return pages.sort((a, b) => {
    const [moduleA = 0, documentA = 0] = rank(a);
    const [moduleB = 0, documentB = 0] = rank(b);
    return moduleA - moduleB || documentA - documentB;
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
