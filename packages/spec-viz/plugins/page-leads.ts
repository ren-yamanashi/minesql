import type { PageTexts } from "../c4/texts.ts";
import { type PageLead, pageTexts, type SitePage } from "../site/pages.ts";
import { type Destination, destinationsOf } from "./destinations.ts";
import { afterMismatch } from "./page-drawing-ids.ts";

/** What tells two destinations apart: the page, and the drawing or the byte table of it. */
function destinationKey({ path, to }: Destination): string {
  if (to === undefined) return path;
  return "drawing" in to ? `${path} drawing ${to.drawing}` : `${path} table ${to.table}`;
}

/**
 * The pages with the links their texts' `leadsTo` lists after each drawing (`leads`, see destinationsOf), in the order
 * of the lists. Throws, listing every mismatch: a drawing a link cannot stand after (see afterMismatch), a link that
 * leads nowhere, and a link that leads where another link after the same drawing leads (a link to a child page, or
 * another of the list).
 */
export function withLeads(pages: SitePage[], texts: Record<string, PageTexts>): SitePage[] {
  const destinationOf = destinationsOf(pages);
  const errors: string[] = [];
  const linked = pages.map((page) => {
    const where = pageTexts(page);
    const leadsTo = texts[where]?.leadsTo;
    if (leadsTo === undefined) return page;
    const mismatch = afterMismatch(page);
    const leads = Object.entries(leadsTo).flatMap(([after, list]) => {
      const why = mismatch(after);
      if (why !== undefined) {
        errors.push(`${where} leadsTo: ${after} ${why}`);
        return [];
      }
      const children = (page.childLinks ?? []).filter((link) => link.after === after);
      const seen = new Set(children.map(({ path, title }) => destinationKey({ path, title })));
      return list.flatMap((to): PageLead[] => {
        const found = destinationOf(to, page.path);
        if ("error" in found) {
          errors.push(`${where} leadsTo ${after}: ${found.error}`);
          return [];
        }
        const key = destinationKey(found);
        if (seen.has(key)) {
          errors.push(`${where} leadsTo ${after}: ${to} leads where another link after the drawing leads`);
          return [];
        }
        seen.add(key);
        return [{ after, ...found }];
      });
    });
    return leads.length > 0 ? { ...page, leads } : page;
  });
  if (errors.length > 0) throw new Error(`the texts do not match the pages:\n${errors.join("\n")}`);
  return linked;
}
