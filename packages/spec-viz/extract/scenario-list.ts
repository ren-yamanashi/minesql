import {
  boxId,
  checkKeys,
  checkOnce,
  checkSameValues,
  readBox,
  readValues,
  readWords,
  type ScenarioBox,
  type StateValues,
} from "./scenario-box.ts";
import { changeWords } from "./scenario-boxes.ts";

/** Items of a list that are counted, not named: `count` of them in a row. */
export interface ListRun {
  count: number;
}

export type ListItem = ScenarioBox | ListRun;

export const isRun = (item: ListItem): item is ListRun => "count" in item;

/**
 * A state drawn as a list from its head to its tail: its items, and `divider`, the place of the one divider (the index
 * of the first item after it), with the values shown beside it.
 */
export interface ListState {
  items: ListItem[];
  divider?: number;
  values?: StateValues;
}

/**
 * The words of a list: its head and its tail; and, each needed only where a step draws it, the unit its items are
 * counted in, the divider and the names of the parts before and after it, what an empty list says, and the marks of
 * an item a step added, removed and moved.
 */
export interface ListWords {
  head: string;
  tail: string;
  unit?: string;
  divider?: string;
  parts?: [string, string];
  empty?: string;
  added?: string;
  removed?: string;
  moved?: string;
}

export function listWords(value: unknown, where: string): ListWords {
  checkKeys(value, ["head", "tail"], ["unit", "divider", "parts", "empty", ...changeWords], where);
  const { parts, ...words } = value;
  const read = readWords(words, ["head", "tail"], ["unit", "divider", "empty", ...changeWords], where);
  if (parts === undefined) return read;
  const [before, after, ...more] = Array.isArray(parts) ? parts : [];
  if (typeof before !== "string" || typeof after !== "string" || more.length > 0) {
    throw new Error(`${where} parts: not the names of the two parts`);
  }
  return { ...read, parts: [before, after] };
}

/** Reads a state of a list. Throws for a state not of the form, a count that is no whole number above 0, and a divider out of the list. */
export function listState(value: unknown, where: string): ListState {
  checkKeys(value, ["items"], ["divider", "values"], where);
  const list = value["items"];
  if (!Array.isArray(list)) throw new Error(`${where} items: not a list of items`);
  const items = list.map((item, index): ListItem => {
    const at = `${where} items ${index}`;
    if (!(typeof item === "object" && item !== null && "count" in item)) return readBox(item, at);
    checkKeys(item, ["count"], [], at);
    const count = item["count"];
    if (typeof count !== "number" || !Number.isInteger(count) || count < 1) {
      throw new Error(`${at} count: not a whole number above 0`);
    }
    return { count };
  });
  checkOnce(
    items.flatMap((item) => (isRun(item) ? [] : [boxId(item)])),
    `${where} items`,
  );
  const divider = value["divider"];
  if (
    divider !== undefined &&
    (typeof divider !== "number" || !Number.isInteger(divider) || divider < 0 || divider > items.length)
  ) {
    throw new Error(`${where} divider: not a place in the list (0 to ${items.length})`);
  }
  return {
    items,
    ...(divider === undefined ? {} : { divider }),
    ...(value["values"] === undefined ? {} : { values: readValues(value["values"], `${where} values`) }),
  };
}

/**
 * Throws when a scenario draws what the words do not name: counted items without a unit, a divider without its word,
 * and an empty list without what it says. Then, when a step's values are not those of the start's.
 */
export function checkListScenario(words: ListWords, start: ListState, steps: ListState[], where: string): void {
  const states = [start, ...steps];
  const needs = (word: keyof ListWords, found: (state: ListState) => boolean, what: string) => {
    if (words[word] === undefined && states.some(found))
      throw new Error(`${where}: ${what}, but the words have no ${word}`);
  };
  needs("unit", (state) => state.items.some(isRun), "items are counted");
  needs("divider", (state) => state.divider !== undefined, "a state has a divider");
  needs("empty", (state) => state.items.length === 0, "a state is empty");
  checkSameValues(start, steps, where);
}
