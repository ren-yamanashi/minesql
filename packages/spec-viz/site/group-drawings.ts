import type { PageFlowGroup, PageNote } from "./flows.ts";

/** A list of the drawings of a group: every key of the group but its part, its class diagrams, notes and joins. */
export type DrawingList = Exclude<keyof PageFlowGroup, "part" | "classes" | "notes" | "joins">;

// A record of every list, so that a list of drawings added to the group does not compile until it is here too.
const listed: Record<DrawingList, true> = {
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
};

/** The lists of the drawings of a group. */
export const drawingLists = Object.keys(listed) as DrawingList[];

/** Whether the group has a drawing in one of its lists or a class diagram of models/ among them. */
export function hasDrawings(group: PageFlowGroup): boolean {
  return drawingLists.some((list) => (group[list] ?? []).length > 0) || (group.classes ?? []).length > 0;
}

/** Whether a list of the group has a drawing of the id. */
function draws(group: PageFlowGroup, id: string): boolean {
  return drawingLists.some((list) => ((group[list] ?? []) as { id: string }[]).some((drawing) => drawing.id === id));
}

/**
 * The groups but those at `dropped`, each kept group with the notes and the joins of the groups left out after its
 * own. The notes below a drawing go to the group kept that draws it, and the joins and the notes below a drawing no
 * group kept draws go to the group `heir` gives the group left out, by its place among `groups`.
 */
export function withoutGroups(
  groups: PageFlowGroup[],
  dropped: number[],
  heir: (from: number) => number | undefined,
): PageFlowGroup[] {
  const kept = groups.flatMap((group, at) => (dropped.includes(at) ? [] : [at]));
  const goesTo = (id: string, from: number) => kept.find((at) => draws(groups[at] as PageFlowGroup, id)) ?? heir(from);
  return kept.map((at) => {
    const group = groups[at] as PageFlowGroup;
    const held = dropped.flatMap((from) =>
      Object.entries(groups[from]?.notes ?? {}).filter(([id]) => goesTo(id, from) === at),
    );
    const heldJoins = dropped.flatMap((from) => (heir(from) === at ? (groups[from]?.joins ?? []) : []));
    if (held.length === 0 && heldJoins.length === 0) return group;
    const notes = [...Object.entries(group.notes ?? {}), ...held].reduce<Record<string, PageNote[]>>(
      (all, [id, own]) => ({ ...all, [id]: [...(all[id] ?? []), ...own] }),
      {},
    );
    const joins = [...(group.joins ?? []), ...heldJoins];
    return {
      ...group,
      ...(Object.keys(notes).length > 0 ? { notes } : {}),
      ...(joins.length > 0 ? { joins } : {}),
    };
  });
}
