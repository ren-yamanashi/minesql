import type { PageFlowGroup } from "./flows.ts";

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
