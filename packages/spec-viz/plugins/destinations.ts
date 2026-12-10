import type { PageFlowGroup } from "../site/flows.ts";
import type { DrawingList } from "../site/group-drawings.ts";
import { pageTables, tableHomes } from "../site/opened-tables.ts";
import type { PageLead, SitePage } from "../site/pages.ts";
import { groupDrawn } from "./drawing-moves.ts";
import { relationOf } from "./page-drawing-ids.ts";

/** Where a link leads: a page, or a drawing or a byte table of it (see PageLead). */
export type Destination = Omit<PageLead, "after">;

/** A drawing a link may lead to: its id, the names the texts give it, the title the page gives it, and its place. */
interface Target {
  id: string;
  names: string[];
  title: string;
  at: number;
}

/** The title the page gives a drawing of a list of its groups: a section laid side by side has none. */
function titleOf(list: DrawingList, drawing: unknown): string {
  if (list === "compares") return "";
  if (list === "byteBands") return (drawing as { table: { title: string } }).table.title;
  return (drawing as { title: string }).title;
}

/**
 * The drawings of the page a link may lead to, in the order the page draws them: the classDiagrams of the specification
 * the parts of its relation's texts draw among the details, the class diagrams of models/ it draws above its other
 * drawings, then the drawings of its main flow and of its flows, each group in the order of its drawings. A drawing of
 * the groups is named by the id the texts key it by, or by that id with the key after it (as `order` names it), and a
 * class diagram by its id.
 */
function pageTargets(page: SitePage): Target[] {
  const shown = relationOf(page);
  const groups: PageFlowGroup[] = [...(page.mainFlow ? [page.mainFlow.group] : []), ...(page.flows ?? [])];
  const placed = new Set(groups.flatMap((group) => (group.classes ?? []).map(({ id }) => id)));
  const classTitle = (id: string) =>
    page.classes?.find((one) => one.id === id)?.title ?? shown?.placed?.find((one) => one.id === id)?.title ?? "";
  const drawn = groupDrawn(groups);
  const above = [
    ...(shown?.classes?.diagrams ?? []),
    ...(page.classes ?? []).filter((diagram) => !placed.has(diagram.id)),
  ].map(({ id, title }): Target => ({ id, names: [id], title, at: 0 }));
  const ofGroups = groups.flatMap((group, at) => {
    const drawings = drawn
      .filter((one) => one.group === at)
      .map((one): Target => {
        const drawing = (group[one.list] as { id: string }[])[one.index] as { id: string };
        return {
          id: drawing.id,
          names: [one.id, `${one.id} ${one.kind}`],
          title: titleOf(one.list, drawing),
          at: one.at,
        };
      });
    const classes = (group.classes ?? []).map(({ id, at: place }) => ({
      id,
      names: [id],
      title: classTitle(id),
      at: place,
    }));
    return [...drawings, ...classes].toSorted((a, b) => a.at - b.at);
  });
  return [...above, ...ofGroups];
}

/**
 * Where a link of the page at `from` leads that is written as `to` in its texts: the page whose path it is (`/` first),
 * or else the page that opens the byte table of its id (see tableHomes), or else the page that draws the drawing of its
 * name (see pageTargets), the first such drawing that page draws. Gives why it leads nowhere instead: a path of no page,
 * a name of a drawing no page draws or more than one page draws, a drawing without a title, and the page itself or a
 * drawing or a byte table of it.
 */
export function destinationsOf(pages: SitePage[]): (to: string, from: string) => Destination | { error: string } {
  const homes = tableHomes(pages);
  const targets = pages.map((page) => ({ page, targets: pageTargets(page) }));
  const resolve = (to: string): Destination | { error: string } => {
    if (to.startsWith("/")) {
      const page = pages.find((one) => one.path === to);
      return page ? { path: page.path, title: page.title } : { error: `${to} is the path of no page` };
    }
    const home = pages.find((one) => one.path === homes.get(to));
    const table = home && pageTables(home).find((one) => one.id === to);
    if (home && table) return { path: home.path, title: home.title, to: { table: to, title: table.title } };
    const drawing = targets.flatMap(({ page, targets: own }) => {
      const first = own.find((one) => one.names.includes(to));
      return first ? [{ page, first }] : [];
    });
    const [only] = drawing;
    if (!only) return { error: `no page draws ${to}` };
    if (drawing.length > 1) {
      return { error: `${to} is drawn by more than one page: ${drawing.map(({ page }) => page.path).join(", ")}` };
    }
    if (only.first.title === "") return { error: `${to} has no title on ${only.page.path} for the link to name` };
    return { path: only.page.path, title: only.page.title, to: { drawing: only.first.id, title: only.first.title } };
  };
  return (to, from) => {
    const found = resolve(to);
    if ("error" in found || found.path !== from) return found;
    return { error: found.to ? `${to} is drawn by the page itself` : `${to} is the page itself` };
  };
}
