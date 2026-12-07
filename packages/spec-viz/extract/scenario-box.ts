import { isRecord, text, textList } from "../c4/yaml-values.ts";

/**
 * A box of a row or a list: its name, the tags on it, and `id`, what it is across the steps when its name changes (its
 * name when left out). Texts are Markdown.
 */
export interface ScenarioBox {
  name: string;
  id?: string;
  tags?: string[];
}

/** What a box is across the steps: its id, or its name. */
export const boxId = (box: ScenarioBox): string => box.id ?? box.name;

/** The values of a state shown beside it, each a name and its text, in the order written. */
export type StateValues = Record<string, string>;

/** Throws when the value is not a mapping, has a key that is neither `required` nor `optional`, or lacks a required one. */
export function checkKeys(
  value: unknown,
  required: readonly string[],
  optional: readonly string[],
  where: string,
): asserts value is Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !required.includes(key) && !optional.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const missing = required.filter((key) => value[key] === undefined);
  if (missing.length > 0) throw new Error(`${where}: no ${missing.join(", ")}`);
}

/** The words of a way of drawing: the `R` ones, and those of the `O` that are written. */
type Words<R extends string, O extends string> = Record<R, string> & Partial<Record<O, string>>;

/** Reads the words of a way of drawing: the `required` ones and those of the `optional` that are written. */
export function readWords<R extends string, O extends string>(
  value: unknown,
  required: readonly R[],
  optional: readonly O[],
  where: string,
): Words<R, O> {
  checkKeys(value, required, optional, where);
  const words = Object.entries(value).map(([key, word]) => [key, text(word, `${where} ${key}`)]);
  return Object.fromEntries(words) as Words<R, O>;
}

/** Reads the boxes of a row or a list. Throws for a box not of the form, and for two boxes that are one (`boxId`). */
export function readBoxes(value: unknown, where: string): ScenarioBox[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list of boxes`);
  const boxes = value.map((box, index) => readBox(box, `${where} ${index}`));
  checkOnce(boxes.map(boxId), where);
  return boxes;
}

export function readBox(value: unknown, where: string): ScenarioBox {
  checkKeys(value, ["name"], ["id", "tags"], where);
  const tags = value["tags"] === undefined ? undefined : textList(value["tags"], `${where} tags`);
  if (tags?.length === 0) throw new Error(`${where} tags: an empty list`);
  return {
    name: text(value["name"], `${where} name`),
    ...(value["id"] === undefined ? {} : { id: text(value["id"], `${where} id`) }),
    ...(tags === undefined ? {} : { tags }),
  };
}

/** Throws when an id names two boxes of one row or list. */
export function checkOnce(ids: string[], where: string): void {
  const twice = ids.filter((id, index) => ids.indexOf(id) !== index);
  if (twice.length > 0) throw new Error(`${where}: more than one box is ${[...new Set(twice)].join(", ")}`);
}

/** Reads the values of a state: a mapping of names to texts, not empty. */
export function readValues(value: unknown, where: string): StateValues {
  if (!isRecord(value) || Object.keys(value).length === 0) throw new Error(`${where}: not a mapping of values`);
  return Object.fromEntries(Object.entries(value).map(([name, shown]) => [name, text(shown, `${where} ${name}`)]));
}

/**
 * Throws when a step's state does not name the values of the start's, in the same order: a value that comes and goes
 * would move the drawing, and one left out would vanish without a word.
 */
export function checkSameValues(start: { values?: StateValues }, steps: { values?: StateValues }[], where: string) {
  const names = (state: { values?: StateValues }) => Object.keys(state.values ?? {}).join("\n");
  const other = steps.findIndex((state) => names(state) !== names(start));
  if (other >= 0) throw new Error(`${where} steps ${other} state: the values are not those of the start`);
}
