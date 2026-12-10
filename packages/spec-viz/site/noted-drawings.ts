import type { PageFlowGroup, PageNote } from "./flows.ts";
import { drawingLists } from "./group-drawings.ts";
import type { SitePage } from "./pages.ts";
import { anchorOf } from "./relation-blocks.ts";
import { relationPlaces } from "./relation-split.ts";
import type { DrawingKind } from "./section-coverage.ts";

/**
 * The ids of the drawings the group draws notes below (src/flow/process-flows.tsx): every drawing of its lists and
 * every class diagram of models/ among them, those a cell of a section laid side by side holds included, which the cell
 * draws with their notes. Tables shown as written are one drawing, with the id of the first of them.
 */
export function groupNotedIds(group: PageFlowGroup): string[] {
  return [...drawingLists, "classes" as const].flatMap((list) =>
    ((group[list] as { id: string }[] | undefined) ?? []).map((drawing) => drawing.id),
  );
}

const groupsOf = (page: SitePage) => [...(page.mainFlow ? [page.mainFlow.group] : []), ...(page.flows ?? [])];

/**
 * The groups that draw the notes of the page's texts below their drawings. A group of a part of the storage engine
 * (`part`) draws none: the page's notes are in its own group (see withDrawings in plugins/page-drawings.ts), and the
 * main flow's group takes those of its diagrams.
 */
const notedGroups = (page: SitePage) => groupsOf(page).filter((group) => group.part === undefined);

/** What the page shows of its relation's texts: those of a relation's page or of its child page. */
const relationOf = (page: SitePage) => page.relation ?? page.relationShown;

/**
 * Whether the page draws the notes of its texts keyed by the id: below a drawing of a group that draws notes (see
 * notedGroups and groupNotedIds), below a class diagram of models/ or a further diagram of the module (in a cell of a
 * section laid side by side too), or at the end of a section its relation's parts show under a heading of their own
 * (see relationPlaces; the id names it as `after` does).
 */
export function drawsNotes(page: SitePage): (id: string) => boolean {
  const ids = new Set([
    ...notedGroups(page).flatMap((group) => groupNotedIds(group)),
    ...(page.classes ?? []).map(({ id }) => id),
    ...(page.moreDiagrams ?? []).map(({ viewId }) => viewId),
  ]);
  const places = new Set(relationPlaces(relationOf(page)?.parts ?? { anchors: {} }));
  return (id) => ids.has(id) || places.has(anchorOf(id));
}

/**
 * The notes of the page's texts (their keys, `keys`) the page does not draw (see drawsNotes), each with why: the page
 * does not draw the drawing (`drawn`, the page's drawings with their kinds), the parts of the relation's texts draw it,
 * or the page draws it where no notes are drawn.
 */
export function notesErrors(
  page: SitePage,
  keys: string[],
  drawn: ReadonlyMap<string, DrawingKind>,
  where: string,
): string[] {
  const noted = drawsNotes(page);
  const relation = new Set((relationOf(page)?.drawn ?? []).map(([id]) => id));
  const why = (id: string): string => {
    const kind = drawn.get(id);
    if (kind === undefined) return "is not drawn";
    if (relation.has(id))
      return `is drawn as a ${kind} by the parts of the relation's texts, which draw no notes below a drawing`;
    return `is drawn as a ${kind} with no notes below it`;
  };
  return keys.filter((id) => !noted(id)).map((id) => `${where} notes: ${id} ${why(id)}`);
}

/**
 * The page with the notes of its groups keyed by a section its relation's parts show under a heading of their own
 * (see drawsNotes) moved to the relation's parts, which draw them at the end of that section, but those keyed by a
 * drawing of a group, which stay below it. A group left with no drawing and no notes is left out: the notes of a page
 * that draws no drawing of a group are in a group of their own (see plugins/page-drawings.ts).
 */
export function withRelationNotes(page: SitePage): SitePage {
  const places = new Set(relationPlaces(relationOf(page)?.parts ?? { anchors: {} }));
  const drawn = new Set(notedGroups(page).flatMap((group) => groupNotedIds(group)));
  const moves = (id: string) => places.has(anchorOf(id)) && !drawn.has(id);
  const moved = (page.flows ?? []).flatMap((group) => Object.entries(group.notes ?? {}).filter(([id]) => moves(id)));
  if (moved.length === 0) return page;
  // Each key stays where it is, so that the page keeps its order (the words of a page are compared in that order).
  const flows = (page.flows ?? []).flatMap((group) => {
    const { notes, ...rest } = group;
    const kept = Object.entries(notes ?? {}).filter(([id]) => !moves(id));
    if (kept.length > 0) return [{ ...group, notes: Object.fromEntries(kept) }];
    return groupNotedIds(rest).length > 0 ? [rest] : [];
  });
  const { relation, relationShown } = page;
  const notes = Object.fromEntries(moved);
  const noted: SitePage = {
    ...page,
    ...(relation && { relation: { ...relation, notes } }),
    ...(relationShown && { relationShown: { ...relationShown, notes } }),
  };
  if (flows.length > 0) return { ...noted, flows };
  const { flows: _flows, ...rest } = noted;
  return rest;
}

/** The notes below the module's further diagrams, keyed by their views. */
const moreNotes = (page: SitePage): [string, PageNote[]][] =>
  (page.moreDiagrams ?? []).flatMap(({ viewId, notes }): [string, PageNote[]][] => (notes ? [[viewId, notes]] : []));

/**
 * The notes the page draws, keyed as its texts key them: below the drawings of its groups and its further diagrams
 * (those below its class diagrams aside) and at the end of the sections of its relation's parts.
 */
export function pageNotes(page: SitePage): Record<string, PageNote[]> {
  return Object.fromEntries([
    ...groupsOf(page).flatMap((group) => Object.entries(group.notes ?? {})),
    ...moreNotes(page),
    ...Object.entries(relationOf(page)?.notes ?? {}),
  ]);
}

/**
 * The notes below the page's drawings by their ids, which a cell of a section laid side by side draws below a drawing
 * it holds: those of its groups, those of its further diagrams, and those of its class diagrams of models/.
 */
export function cellNotes(page: SitePage): Map<string, PageNote[]> {
  return new Map([
    ...groupsOf(page).flatMap((group) => Object.entries(group.notes ?? {})),
    ...moreNotes(page),
    ...(page.classes ?? []).flatMap(({ id, notes }): [string, PageNote[]][] => (notes ? [[id, notes]] : [])),
  ]);
}
