import { parse } from "yaml";
import { isRecord, text } from "../c4/yaml-values.ts";

/**
 * Which items of one drawing of the page (`from`) light which items of another (`to`): each item of `from` names the
 * items of `to` it lights (`items`), or the cells of a column of `from`, a table, name them (`by`).
 */
export interface JoinModel {
  /** The drawing whose items the reader chooses or points at: a table's id, or a tree's model. */
  from: string;
  /** The drawing whose items light: `overview`, a flowchart's id or model, or a table's id. */
  to: string;
  /** The names of the items of `to` each item of `from` lights, keyed by the name of the item of `from`. */
  items?: Record<string, string[]>;
  /** The header of the column of `from` whose cells name, separated by 、, the items of `to` each row lights. */
  by?: string;
}

/**
 * Reads the YAML of a model of joins (`joins:` with `from`, `to`, and `items` or `by`). Throws when it is not of this
 * form: a key it does not know, `items` and `by` both or neither, and an item that names no items to light.
 */
export function parseJoinModel(source: string, where: string): JoinModel {
  const document: unknown = parse(source);
  const joins = isRecord(document) ? document["joins"] : undefined;
  if (!isRecord(joins)) throw new Error(`${where} joins: not a mapping`);
  const unknownKeys = Object.keys(joins).filter((key) => !["from", "to", "items", "by"].includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where} joins: unknown keys ${unknownKeys.join(", ")}`);
  const from = words(joins["from"], `${where} joins from`);
  const to = words(joins["to"], `${where} joins to`);
  if (from === to) throw new Error(`${where} joins: from and to are the same drawing`);
  const { items, by } = joins;
  if ((items === undefined) === (by === undefined)) throw new Error(`${where} joins: not one of items and by`);
  if (by !== undefined) return { from, to, by: words(by, `${where} joins by`) };
  if (!isRecord(items) || Object.keys(items).length === 0) throw new Error(`${where} joins items: not a mapping`);
  const lit = Object.entries(items).map(([item, names]) => {
    const at = `${where} joins items ${item}`;
    if (!Array.isArray(names) || names.length === 0) throw new Error(`${at}: not a list with an entry`);
    return [item, names.map((name, index) => words(name, `${at} ${index}`))] as const;
  });
  return { from, to, items: Object.fromEntries(lit) };
}

function words(value: unknown, where: string): string {
  const read = text(value, where);
  if (read === "") throw new Error(`${where}: empty`);
  return read;
}
