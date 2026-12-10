import { type PageCompare, pageHeldDrawings } from "../site/compare.ts";
import type { PageFlowGroup } from "../site/flows.ts";
import type { SitePage } from "../site/pages.ts";
import { anchorOf } from "../site/relation-blocks.ts";
import { relationPlaces } from "../site/relation-split.ts";
import type { DrawingKind } from "../site/section-coverage.ts";

const of = (found: { id: string }[] | undefined, kind: DrawingKind) =>
  (found ?? []).map((drawing): [string, DrawingKind] => [drawing.id, kind]);

/** The tables laid in the columns of the sections laid side by side. */
const comparedTables = (compares: PageCompare[]) =>
  compares.flatMap((compare) =>
    compare.rows.flatMap((row) => [...row.left, ...row.right].flatMap((cell) => (cell.kind === "table" ? [cell] : []))),
  );

/** What the page shows of its relation's texts: those of a relation's page or of its child page. */
export const relationOf = (page: SitePage) => page.relation ?? page.relationShown;

/** The drawings of a group of the page's flows with their kinds: a matrix and a byte table drawn as a band are tables. */
function groupDrawingKinds(group: PageFlowGroup): [string, DrawingKind][] {
  return [
    ...of(group.flows, "flowchart"),
    ...of(group.sequences, "sequenceDiagram"),
    ...of(group.states, "stateDiagram"),
    ...of(group.choices, "table"),
    ...of(
      (group.specTables ?? []).flatMap((drawing) => drawing.tables),
      "table",
    ),
    ...of(group.prose, "prose"),
    ...of(group.intervals, "interval"),
    ...of(group.links, "links"),
    ...of(group.ranges, "ranges"),
    ...of(group.timelines, "timeline"),
    ...of(group.trees, "tree"),
    ...of(group.scenarios, "scenario"),
    ...of(group.syntax, "syntax"),
    ...of(group.bands, "band"),
    ...of(group.matrices, "table"),
    ...of(group.byteBands, "table"),
    ...of(group.formulas, "formula"),
    ...of(comparedTables(group.compares ?? []), "table"),
  ];
}

const groupDrawingIds = (group: PageFlowGroup) => groupDrawingKinds(group).map(([id]) => id);

/** Every drawing and table the page draws with its kind, in the order found: an id twice names two drawings. */
export function drawingIds(page: SitePage): [string, DrawingKind][] {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  return [
    [page.viewId, "view"],
    ...of(
      page.moreDiagrams?.map((more) => ({ id: more.viewId })),
      "view",
    ),
    ...groups.flatMap(groupDrawingKinds),
    ...of(
      (page.layouts ?? []).flatMap((group) => group.tables),
      "table",
    ),
    ...of(page.classes, "classDiagram"),
    ...of(comparedTables((page.chooser?.options ?? []).map((option) => option.compare)), "table"),
    ...of(
      page.drawnTables?.map((id) => ({ id })),
      "table",
    ),
    ...(relationOf(page)?.drawn ?? []),
  ];
}

/**
 * Why a link cannot stand after the drawing `after` of the page, as the rest of a sentence after the drawing's id; none
 * when it can. A link stands after a drawing of the page's flows, a class diagram of models/ the page draws, and a
 * section the parts of its relation's texts show under a heading of their own, but not after a drawing a cell of a
 * section laid side by side holds.
 */
export function afterMismatch(page: SitePage): (after: string) => string | undefined {
  const linkable = new Set([
    ...[...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])].flatMap(groupDrawingIds),
    ...(page.classes ?? []).map(({ id }) => id),
  ]);
  const shown = relationOf(page);
  const places = new Set(shown ? relationPlaces(shown.parts) : []);
  const held = new Set(pageHeldDrawings(page));
  const inCell = "is drawn in a cell of a section laid side by side, which does not draw the link after it";
  const nowhere =
    "is not a drawing of the page's flows nor a class diagram of models/ the page draws" +
    (shown ? " nor a section the relation's texts show under a heading" : "");
  return (after) => {
    if (places.has(anchorOf(after)) || (!held.has(after) && linkable.has(after))) return undefined;
    return held.has(after) ? inCell : nowhere;
  };
}
