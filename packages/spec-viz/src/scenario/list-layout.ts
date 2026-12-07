import { isRun, type ListItem, type ListState, type ListWords } from "../../extract/scenario-list.ts";

/** How many items the list's items stand for: a box is one, counted items are their count. */
export function listLength(items: ListItem[]): number {
  return items.reduce((sum, item) => sum + (isRun(item) ? item.count : 1), 0);
}

/** A part of a list, on one side of its divider: its name (where the words have one), its items and their length. */
export interface ListPart {
  name?: string;
  items: ListItem[];
  length: number;
}

/** The parts of the list: the items before and after its divider, or all of them in one part when it has none. */
export function listParts(state: ListState, words: Pick<ListWords, "parts">): ListPart[] {
  const { items, divider } = state;
  if (divider === undefined) return [{ items, length: listLength(items) }];
  return [items.slice(0, divider), items.slice(divider)].map((part, index) => {
    const name = words.parts?.[index];
    return { ...(name === undefined ? {} : { name }), items: part, length: listLength(part) };
  });
}
