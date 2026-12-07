import { moduleColors } from "../c4/colors.ts";
import { moreViewId } from "../c4/module-view.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { SpecData } from "../extract/types.ts";
import { type MainFlow, type PageFlowGroup, takeMainFlow } from "./flows.ts";
import type { LayoutGroup } from "./layouts.ts";
import type { PageClassDiagram } from "./models.ts";
import type { PageReferences } from "./references.ts";
import type { RelationContent } from "./relations.ts";

/** A page of the site: the overview, a module with its diagram, or a relation of the overview with its specification. */
export interface SitePage {
  /** `/` for the overview, `/<slug>` for a module or a relation. */
  path: string;
  /** The LikeC4 view the page shows; a relation's page shows none and has its slug. */
  viewId: string;
  title: string;
  /** What the page wants the reader to understand, shown at the top of the page. */
  purpose?: string;
  /** The module's further diagrams, each drawn below the first one under its title. */
  moreDiagrams?: { viewId: string; title: string }[];
  /** The module's color, or the color of the relation's line; undefined for the overview. */
  color?: string;
  /** The byte tables of the module's documents, drawn below the diagram. */
  layouts?: LayoutGroup[];
  /** The flowcharts of the 処理の流れ of the module's documents, drawn between the diagram and the byte tables. */
  flows?: PageFlowGroup[];
  /** The diagram of the 処理の流れ drawn before the others (`flows`). */
  mainFlow?: MainFlow;
  /** What the page of a relation shows in place of a diagram. */
  relation?: RelationContent;
  /** The class diagrams of models/, each drawn below the diagram of the parts it follows. */
  classes?: PageClassDiagram[];
  /** The lists of references of the page's documents, drawn at the end of the page. */
  references?: PageReferences[];
}

export const overviewPage: SitePage = { path: "/", viewId: "index", title: "全体像" };

/** The overview, then the modules in the order of the module table. */
export function sitePages(spec: SpecData): SitePage[] {
  return [
    overviewPage,
    ...spec.modules.map((module) => ({
      path: `/${module.slug}`,
      viewId: module.slug,
      title: module.entry.name,
      ...(module.moreFlowcharts
        ? {
            moreDiagrams: module.moreFlowcharts.map((more, index) => ({
              viewId: moreViewId(module.slug, index),
              title: more.title,
            })),
          }
        : {}),
      ...(moduleColors[module.slug] ? { color: moduleColors[module.slug] } : {}),
    })),
  ];
}

/**
 * The page with what its texts add to it: the purpose at its top, the titles of its further diagrams, and the
 * flowcharts and sequence diagrams of its 処理の流れ (`flows`) with the main one (the texts' `mainFlow`) taken out to be
 * drawn first.
 */
export function withPageTexts(page: SitePage, texts: PageTexts | undefined, flows: PageFlowGroup[]): SitePage {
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
          })),
        }
      : {}),
    ...(split.rest.length > 0 ? { flows: split.rest } : {}),
    ...("main" in split ? { mainFlow: split.main } : {}),
  };
}
