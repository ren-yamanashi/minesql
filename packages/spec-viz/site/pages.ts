import { moduleColors } from "../c4/colors.ts";
import { mergedViews } from "../c4/element-views.ts";
import { moreViewId } from "../c4/module-view.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { ModuleSpec, SpecData } from "../extract/types.ts";
import type { ChildPage } from "./children.ts";
import type { PageChooser } from "./compare.ts";
import { type MainFlow, type PageFlowGroup, type PageNote, takeMainFlow } from "./flows.ts";
import type { LayoutGroup } from "./layouts.ts";
import type { PageClassDiagram } from "./models.ts";
import type { RelationShown } from "./relation-split.ts";
import type { RelationContent } from "./relations.ts";
import type { PageSupport } from "./support.ts";

/** A page of the site: the overview, a module with its diagram, or a relation of the overview with its specification. */
export interface SitePage {
  /** `/` for the overview, `/<slug>` for a module or a relation. */
  path: string;
  /** The LikeC4 view the page shows; a relation's page shows none and has its slug. */
  viewId: string;
  title: string;
  /** What the page wants the reader to understand, shown at the top of the page. */
  purpose?: string;
  /**
   * The module's further diagrams, each drawn below the first one under its title, with the items of the specification
   * shown below it (see diagramNotes in site/models.ts).
   */
  moreDiagrams?: { viewId: string; title: string; notes?: PageNote[] }[];
  /** The module's color, or the color of the relation's line; undefined for the overview. */
  color?: string;
  /**
   * The byte tables of the module's documents, drawn below the diagram; none on a page of byte tables, which draws them
   * among its drawings (`flows`).
   */
  layouts?: LayoutGroup[];
  /** The flowcharts of the 処理の流れ of the module's documents, drawn between the diagram and the byte tables. */
  flows?: PageFlowGroup[];
  /** The diagram of the 処理の流れ drawn before the others (`flows`). */
  mainFlow?: MainFlow;
  /** What the page of a relation shows in place of a diagram. */
  relation?: RelationContent;
  /** What a child page of a relation shows of the relation's texts, before what its own texts add. */
  relationShown?: RelationShown;
  /** The class diagrams of models/, each drawn below the diagram of the parts it follows. */
  classes?: PageClassDiagram[];
  /** A child page's texts (`<module>/<name>`), when they are not the texts of `viewId`. */
  texts?: string;
  /** The path of the page a child page is under: its module's page or another child page. */
  parent?: string;
  /** A child page whose document has no diagram of its parts: the page draws none at its top. */
  withoutDiagram?: true;
  /**
   * A child page an element opens, whose diagram draws the element with the few elements around it (see
   * c4/element-views.ts): its card is no taller than the diagram.
   */
  elementView?: true;
  /**
   * A child page of byte tables (`tables`, see site/children.ts), whose drawings are byte tables drawn as bands, or of
   * drawings alone: its drawings are under the heading of byte layouts.
   */
  bytes?: true;
  /** The page's child pages, each linked to after the page's drawing `after`. */
  childLinks?: { after: string; path: string; title: string }[];
  /** The page's child pages of reference documents, linked to at the end of the page. */
  referenceLinks?: { path: string; title: string }[];
  /** The links to other pages and to their drawings and byte tables (`leadsTo`), each after the page's drawing `after`. */
  leads?: PageLead[];
  /** The elements of the diagram the reader chooses one of, to see its section below the diagram. */
  chooser?: PageChooser;
  /**
   * A page of documents no module's directory holds (see extract/across-documents.ts), or a child page of one: listed
   * apart from the modules, with its drawings under a heading of their own.
   */
  across?: true;
  /** The tables of the specification the page's diagram draws a row of as each of its elements, by their ids. */
  drawnTables?: string[];
  /** The tables of support of MySQL's features the page shows: its module's, or every module's on the page of support. */
  support?: PageSupport;
}

/**
 * A link after a drawing of the page to another page (`path`, with its title), or to a drawing or a byte table of it
 * (`to`, by its id, with the title the page gives it): the drawing is brought into view, and the table is opened.
 */
export interface PageLead {
  after: string;
  path: string;
  title: string;
  to?: { drawing: string; title: string } | { table: string; title: string };
}

export const overviewPage: SitePage = { path: "/", viewId: "index", title: "Overview" };

/** The texts a page is drawn with (texts/<id>.yaml). */
export const pageTexts = (page: SitePage): string => page.texts ?? page.viewId;

/** The pages above a child page among `pages`, from its module's page down to the page right above it. */
export function ancestorPages(pages: SitePage[], page: SitePage): SitePage[] {
  const above = page.parent === undefined ? undefined : pages.find((candidate) => candidate.path === page.parent);
  return above ? [...ancestorPages(pages, above), above] : [];
}

/**
 * The overview, then the modules in the order of the module table, then the pages of the documents no module's
 * directory holds (`across`), each followed by its child pages. A child page shows the diagram of its document's parts
 * or of its element, which its module's page does not show below its first one (nor a diagram drawn into that one, see
 * mergedViews); a page of `across` draws no diagram.
 */
export function sitePages(spec: SpecData, children: ChildPage[] = [], across: ModuleSpec[] = []): SitePage[] {
  const links = (texts: string) => childPageLinks(children, texts);
  const merged = mergedViews(spec.modules, children);
  const withChildren = (module: ModuleSpec, page: SitePage, color: string | undefined): SitePage[] => [
    page,
    ...childSitePages(
      children.filter((child) => child.module === module.slug),
      children,
      color,
    ).map((child): SitePage => (page.across ? { ...child, across: true } : child)),
  ];
  return [
    overviewPage,
    ...spec.modules.flatMap((module) => {
      const color = moduleColors[module.slug];
      const own = children.filter((child) => child.module === module.slug);
      const more = (module.moreFlowcharts ?? [])
        .map((flowchart, index) => ({ viewId: moreViewId(module.slug, index), title: flowchart.title }))
        .filter((diagram) => !own.some((child) => child.view === diagram.viewId) && !merged.has(diagram.viewId));
      const page: SitePage = {
        path: `/${module.slug}`,
        viewId: module.slug,
        title: module.entry.name,
        ...(more.length > 0 ? { moreDiagrams: more } : {}),
        ...(color ? { color } : {}),
        ...links(module.slug),
      };
      return withChildren(module, page, color);
    }),
    ...across.flatMap((module) =>
      withChildren(
        module,
        {
          path: `/${module.slug}`,
          viewId: module.slug,
          title: module.entry.name,
          withoutDiagram: true,
          across: true,
          ...links(module.slug),
        },
        undefined,
      ),
    ),
  ];
}

/** The links of the page whose texts are `texts` to its child pages: after its drawings, and to those of `reference/`. */
export function childPageLinks(children: ChildPage[], texts: string): Pick<SitePage, "childLinks" | "referenceLinks"> {
  const below = children.filter((child) => child.parent === texts);
  const linked = below.flatMap(({ after, path, title }) => (after === undefined ? [] : [{ after, path, title }]));
  const references = below.filter((child) => child.reference).map(({ path, title }) => ({ path, title }));
  return {
    ...(linked.length > 0 ? { childLinks: linked } : {}),
    ...(references.length > 0 ? { referenceLinks: references } : {}),
  };
}

/** Whether the child page draws drawings of other pages alone: no document, sections or byte tables. */
const drawingsAlone = (child: ChildPage) =>
  [child.document, child.sections, child.tables].every((given) => given === undefined);

/**
 * Whether the child page is a page of byte tables or of drawings alone, which draws its byte tables among its other
 * drawings under the heading of byte layouts.
 */
export const bytesPage = (child: ChildPage): boolean => child.tables !== undefined || drawingsAlone(child);

/** The pages of the child pages `own` (of one module or relation) in the color of their page, each with its links. */
export function childSitePages(own: ChildPage[], children: ChildPage[], color: string | undefined): SitePage[] {
  return own.map((child) => ({
    path: child.path,
    viewId: child.view ?? child.id,
    title: child.title,
    texts: child.id,
    parent: `/${child.parent}`,
    ...(child.view === undefined ? { withoutDiagram: true as const } : {}),
    ...(child.element === undefined ? {} : { elementView: true as const }),
    ...(bytesPage(child) ? { bytes: true as const } : {}),
    ...(color ? { color } : {}),
    ...childPageLinks(children, child.id),
  }));
}

/**
 * The sections each further diagram of the module is drawn from, keyed by its view: the section of the storage
 * engine's README under the diagram's title, or the 構成要素 section of the diagram's document.
 */
export function moreDiagramSections(module: ModuleSpec): Record<string, string[]> {
  return Object.fromEntries(
    (module.moreFlowcharts ?? []).map((more, index) => [
      moreViewId(module.slug, index),
      [more.document === undefined ? `${module.sources[0] ?? ""}#${more.title}` : `${more.document}#構成要素`],
    ]),
  );
}

/**
 * The page with what its texts add to it: the purpose at its top, the titles of its further diagrams with the notes
 * below them (`notes`, keyed by their views), and the flowcharts and sequence diagrams of its 処理の流れ (`flows`) with
 * the main one (the texts' `mainFlow`) taken out to be drawn first.
 */
export function withPageTexts(
  page: SitePage,
  texts: PageTexts | undefined,
  flows: PageFlowGroup[],
  notes: Record<string, PageNote[]> = {},
): SitePage {
  const { purpose, mainFlow, views } = texts ?? {};
  const split = mainFlow ? takeMainFlow(flows, mainFlow, page.viewId) : { rest: flows };
  return {
    ...page,
    ...(purpose ? { purpose } : {}),
    ...(page.moreDiagrams
      ? {
          moreDiagrams: page.moreDiagrams.map((more) => ({
            ...more,
            title: views?.[more.viewId]?.title ?? more.title,
            ...(notes[more.viewId] ? { notes: notes[more.viewId] } : {}),
          })),
        }
      : {}),
    ...(split.rest.length > 0 ? { flows: split.rest } : {}),
    ...("main" in split ? { mainFlow: split.main } : {}),
  };
}
