import { text } from "../c4/yaml-values.ts";
import {
  checkKeys,
  checkSameValues,
  readBoxes,
  readValues,
  readWords,
  type ScenarioBox,
  type StateValues,
} from "./scenario-box.ts";

/** A row of boxes side by side, named when the state has more than one row. */
export interface BoxRow {
  name?: string;
  boxes: ScenarioBox[];
}

/** A state drawn as rows of boxes, with the values shown beside them. */
export interface BoxesState {
  rows: BoxRow[];
  values?: StateValues;
}

/**
 * The words of rows of boxes, each needed only where a step draws it: what an empty row says, and the marks of a box
 * a step added, removed and moved.
 */
export interface BoxesWords {
  empty?: string;
  added?: string;
  removed?: string;
  moved?: string;
}

export const changeWords = ["added", "removed", "moved"] as const;

export function boxesWords(value: unknown, where: string): BoxesWords {
  return readWords(value, [], ["empty", ...changeWords], where);
}

/** Reads a state of rows of boxes. Throws for a state not of the form, and for rows of no name beside another row. */
export function boxesState(value: unknown, where: string): BoxesState {
  checkKeys(value, ["rows"], ["values"], where);
  const list = value["rows"];
  if (!Array.isArray(list) || list.length === 0) throw new Error(`${where} rows: not a list of rows`);
  const rows = list.map((row, index): BoxRow => {
    const at = `${where} rows ${index}`;
    checkKeys(row, ["boxes"], ["name"], at);
    const boxes = readBoxes(row["boxes"], `${at} boxes`);
    if (row["name"] === undefined) {
      if (list.length > 1) throw new Error(`${at}: no name, beside another row`);
      return { boxes };
    }
    return { name: text(row["name"], `${at} name`), boxes };
  });
  return value["values"] === undefined ? { rows } : { rows, values: readValues(value["values"], `${where} values`) };
}

/**
 * Throws when a step's state does not have the rows of the start's, by name and in the same order, or its values, and
 * when a row is empty but the words do not say what an empty row says.
 */
export function checkBoxesScenario(words: BoxesWords, start: BoxesState, steps: BoxesState[], where: string): void {
  const names = (state: BoxesState) => state.rows.map((row) => row.name ?? "").join("\n");
  const other = steps.findIndex((state) => names(state) !== names(start));
  if (other >= 0) throw new Error(`${where} steps ${other} state: the rows are not those of the start`);
  checkSameValues(start, steps, where);
  const empty = [start, ...steps].some((state) => state.rows.some((row) => row.boxes.length === 0));
  if (empty && words.empty === undefined) throw new Error(`${where}: a row is empty, but the words have no empty`);
}
