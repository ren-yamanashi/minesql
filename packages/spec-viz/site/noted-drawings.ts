import { pageHeldDrawings } from "./compare.ts";
import type { PageFlowGroup, PageNote } from "./flows.ts";
import type { SitePage } from "./pages.ts";
import { anchorOf } from "./relation-blocks.ts";
import { relationPlaces } from "./relation-split.ts";
import type { DrawingKind } from "./section-coverage.ts";

/** The lists of a group of the page's flows that hold drawings: each drawing has its id and its place in the group. */
type DrawingList = {
  [K in keyof PageFlowGroup]-?: NonNullable<PageFlowGroup[K]> extends { id: string; at: number }[] ? K : never;
}[keyof PageFlowGroup];

/**
 * Every list of a group's drawings. A group draws each of its drawings with the notes keyed by the drawing's id below
 * it (src/flow/process-flows.tsx), so that a list of drawings a group gets has to be named here, or the types fail.
 */
const drawingLists: Record<DrawingList, true> = {
  flows: true,
  sequences: true,
  states: true,
  choices: true,
  specTables: true,
  prose: true,
  intervals: true,
  links: true,
  ranges: true,
  timelines: true,
  trees: true,
  scenarios: true,
  syntax: true,
  bands: true,
  matrices: true,
  byteBands: true,
  formulas: true,
  compares: true,
  classes: true,
};

/**
 * The ids of the drawings the group draws notes below: every drawing of its lists but those a cell of a section laid
 * side by side holds (`held`), which the cell draws without notes. Tables shown as written are one drawing, with the id
 * of the first of them.
 */
export function groupNotedIds(group: PageFlowGroup, held: ReadonlySet<string>): string[] {
  return (Object.keys(drawingLists) as DrawingList[])
    .flatMap((list) => ((group[list] as { id: string }[] | undefined) ?? []).map((drawing) => drawing.id))
    .filter((id) => !held.has(id));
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
 * notedGroups and groupNotedIds), below a class diagram of models/ no cell of a section laid side by side holds, or at
 * the end of a section its relation's parts show under a heading of their own (see relationPlaces; the id names it as
 * `after` does).
 */
export function drawsNotes(page: SitePage): (id: string) => boolean {
  const held = new Set(pageHeldDrawings(page));
  const ids = new Set([
    ...notedGroups(page).flatMap((group) => groupNotedIds(group, held)),
    ...(page.classes ?? []).flatMap(({ id }) => (held.has(id) ? [] : [id])),
  ]);
  const places = new Set(relationPlaces(relationOf(page)?.parts ?? { anchors: {} }));
  return (id) => ids.has(id) || places.has(anchorOf(id));
}

/**
 * The notes of the page's texts (their keys, `keys`) the page does not draw (see drawsNotes), each with why: the page
 * does not draw the drawing (`drawn`, the page's drawings with their kinds), a cell of a section laid side by side
 * holds it, the parts of the relation's texts draw it, or the page draws it where no notes are drawn.
 */
export function notesErrors(
  page: SitePage,
  keys: string[],
  drawn: ReadonlyMap<string, DrawingKind>,
  where: string,
): string[] {
  const noted = drawsNotes(page);
  const held = new Set(pageHeldDrawings(page));
  const relation = new Set((relationOf(page)?.drawn ?? []).map(([id]) => id));
  const why = (id: string): string => {
    const kind = drawn.get(id);
    if (kind === undefined) return "is not drawn";
    if (held.has(id)) return "is drawn in a cell of a section laid side by side, which does not draw its notes";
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
  const held = new Set(pageHeldDrawings(page));
  const drawn = new Set(notedGroups(page).flatMap((group) => groupNotedIds(group, held)));
  const moves = (id: string) => places.has(anchorOf(id)) && !drawn.has(id);
  const moved = (page.flows ?? []).flatMap((group) => Object.entries(group.notes ?? {}).filter(([id]) => moves(id)));
  if (moved.length === 0) return page;
  // Each key stays where it is, so that the page keeps its order (the words of a page are compared in that order).
  const flows = (page.flows ?? []).flatMap((group) => {
    const { notes, ...rest } = group;
    const kept = Object.entries(notes ?? {}).filter(([id]) => !moves(id));
    if (kept.length > 0) return [{ ...group, notes: Object.fromEntries(kept) }];
    return groupNotedIds(rest, new Set()).length > 0 ? [rest] : [];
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

/**
 * The notes the page draws, keyed as its texts key them: below the drawings of its groups (those below its class
 * diagrams aside) and at the end of the sections of its relation's parts.
 */
export function pageNotes(page: SitePage): Record<string, PageNote[]> {
  return Object.fromEntries([
    ...groupsOf(page).flatMap((group) => Object.entries(group.notes ?? {})),
    ...Object.entries(relationOf(page)?.notes ?? {}),
  ]);
}
