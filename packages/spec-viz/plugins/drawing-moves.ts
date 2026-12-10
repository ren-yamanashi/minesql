import type { PageFlowGroup, PageNote } from "../site/flows.ts";
import { type DrawingList, drawingLists, hasDrawings } from "../site/group-drawings.ts";

/** The key of the texts that names a drawing of each list of a group by its id. */
const kinds: Record<DrawingList, string> = {
  flows: "flows",
  sequences: "sequences",
  states: "states",
  choices: "choices",
  specTables: "tables",
  prose: "prose",
  intervals: "intervals",
  links: "links",
  ranges: "ranges",
  timelines: "timelines",
  trees: "trees",
  scenarios: "scenarios",
  syntax: "syntax",
  bands: "bands",
  matrices: "matrices",
  byteBands: "bands",
  formulas: "formulas",
  compares: "compare",
};

/** The lists of the drawings of a group, each with the key of the texts that names a drawing of it by its id. */
const lists = drawingLists.map((list) => [list, kinds[list]] as const);

/** What the lists of a group have in common: each drawing's id, the place it is drawn at, and a section's own. */
type Placed = { id: string; at: number; section?: string };

const listOf = (group: PageFlowGroup | undefined, list: DrawingList) => group?.[list] as Placed[] | undefined;

/** A drawing of a group: where it is, the id the texts key it by and the key, and the place the page draws it at. */
export interface Drawn {
  group: number;
  list: DrawingList;
  index: number;
  id: string;
  kind: string;
  at: number;
}

/** The id the texts key a drawing by: a section laid side by side and the formulas of a section by the section's. */
function keyOf(list: DrawingList, drawing: Placed): string {
  if (list === "compares" && drawing.section !== undefined) return drawing.section;
  return list === "formulas" ? drawing.id.replace(/ \(formula\)$/, "") : drawing.id;
}

/** The drawings of the groups, each by the id the texts key it by (see keyOf). */
export function groupDrawn(groups: PageFlowGroup[]): Drawn[] {
  return groups.flatMap((group, at) =>
    lists.flatMap(([list, kind]) =>
      (listOf(group, list) ?? []).map((drawing, index): Drawn => ({
        group: at,
        list,
        index,
        id: keyOf(list, drawing),
        kind,
        at: drawing.at,
      })),
    ),
  );
}

/**
 * Where the page draws a drawing (`group`, `at`): a drawing of its groups (`drawn`), or a class diagram of models/ the
 * page would draw above its groups (by its file, `id`).
 */
export type Move = ({ drawn: Drawn } | { id: string }) & { group: number; at: number };

/**
 * The groups with each drawing of `moves` drawn in its group at its place and not where it was, a class diagram of
 * models/ among the drawings of its group (`classes`, by its file). The notes below a drawing that leaves its group go
 * with it, and a group left with no drawing is left out, its joins and the notes below the other groups' drawings going
 * to the group its first drawing went to.
 */
export function movedGroups(groups: PageFlowGroup[], moves: Move[]): PageFlowGroup[] {
  const moving = moves.flatMap((move) => {
    if (!("drawn" in move)) return [];
    const drawing = listOf(groups[move.drawn.group], move.drawn.list)?.[move.drawn.index];
    return drawing ? [{ ...move.drawn, drawing, to: move.group, place: move.at }] : [];
  });
  const moveOf = (group: number, list: DrawingList, index: number) =>
    moving.find((move) => move.group === group && move.list === list && move.index === index);
  const leaving = moving.filter((move) => move.to !== move.group);
  const notesOf = (id: string) => groups.flatMap((group) => group.notes?.[id] ?? []);
  const moved = groups.map((group, at): PageFlowGroup => {
    const drawings = lists.flatMap(([list]) => {
      const own = listOf(group, list);
      const kept = (own ?? []).flatMap((drawing, index) => {
        const move = moveOf(at, list, index);
        return move && move.to !== at ? [] : [{ ...drawing, at: move?.place ?? drawing.at }];
      });
      const arriving = leaving
        .filter((move) => move.to === at && move.list === list)
        .map((move) => ({ ...move.drawing, at: move.place }));
      const all = [...kept, ...arriving];
      return own === undefined && all.length === 0 ? [] : [[list, all] as const];
    });
    // A list all of whose drawings left the group is left out, but the flowcharts, which a group always has.
    const emptied = drawings.flatMap(([list, all]) =>
      all.length === 0 && list !== "flows" && (listOf(group, list) ?? []).length > 0 ? [list] : [],
    );
    const away = new Set(leaving.filter((move) => move.to !== at).map((move) => move.drawing.id));
    const notes = [
      ...Object.entries(group.notes ?? {}).filter(([id]) => !away.has(id)),
      ...leaving
        .filter((move) => move.to === at && group.notes?.[move.drawing.id] === undefined)
        .flatMap((move): [string, PageNote[]][] => {
          const own = notesOf(move.drawing.id);
          return own.length > 0 ? [[move.drawing.id, own]] : [];
        }),
    ];
    const classes = [
      ...(group.classes ?? []),
      ...moves.flatMap((move) => ("id" in move && move.group === at ? [{ id: move.id, at: move.at }] : [])),
    ];
    // Spread over the group, so that its keys stay in their order.
    const entries = Object.entries({
      ...group,
      ...Object.fromEntries(drawings),
      notes: Object.fromEntries(notes),
      ...(classes.length > 0 ? { classes } : {}),
    });
    const left = new Set<string>([...emptied, ...(notes.length > 0 ? [] : ["notes"])]);
    return Object.fromEntries(entries.filter(([key]) => !left.has(key))) as unknown as PageFlowGroup;
  });
  const sources = new Set(leaving.map((move) => move.group));
  const dropped = moved.flatMap((group, at) => (sources.has(at) && !hasDrawings(group) ? [at] : []));
  const heir = (from: number) => leaving.find((move) => move.group === from)?.to;
  const heldBy = (at: number) => dropped.flatMap((from) => (heir(from) === at ? (moved[from] ?? []) : []));
  return moved.flatMap((group, at) => (dropped.includes(at) ? [] : [withHeld(group, heldBy(at))]));
}

/** The group with the notes and the joins of `held`, the groups left out, after its own. */
function withHeld(group: PageFlowGroup, held: PageFlowGroup[]): PageFlowGroup {
  if (held.length === 0) return group;
  const notes = [group, ...held]
    .flatMap((one) => Object.entries(one.notes ?? {}))
    .reduce<Record<string, PageNote[]>>((all, [id, own]) => ({ ...all, [id]: [...(all[id] ?? []), ...own] }), {});
  const joins = [group, ...held].flatMap((one) => one.joins ?? []);
  return {
    ...group,
    ...(Object.keys(notes).length > 0 ? { notes } : {}),
    ...(joins.length > 0 ? { joins } : {}),
  };
}
