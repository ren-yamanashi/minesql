import { moduleColors } from "../c4/colors.ts";
import type { SpecData } from "../extract/types.ts";
import type { LayoutGroup } from "./layouts.ts";

/** A page of the site: the overview, or a module with its diagram. */
export interface SitePage {
  /** `/` for the overview, `/<slug>` for a module. */
  path: string;
  /** The LikeC4 view the page shows. */
  viewId: string;
  title: string;
  /** The module's color; undefined for the overview. */
  color?: string;
  /** The documents the diagram is drawn from, relative to docs/specification. */
  sources: string[];
  /** The byte tables of the module's documents, drawn below the diagram. */
  layouts?: LayoutGroup[];
}

export const overviewPage: SitePage = { path: "/", viewId: "index", title: "全体像", sources: ["README.md"] };

/** The overview, then the modules in the order of the module table. */
export function sitePages(spec: SpecData): SitePage[] {
  return [
    overviewPage,
    ...spec.modules.map((module) => ({
      path: `/${module.slug}`,
      viewId: module.slug,
      title: module.entry.name,
      ...(moduleColors[module.slug] ? { color: moduleColors[module.slug] } : {}),
      sources: module.sources,
    })),
  ];
}
