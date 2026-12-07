import { parse } from "yaml";
import { isRecord, text } from "../c4/yaml-values.ts";

/** An item of a side: its name, the words drawn beside the name, and the items drawn inside it (a box). */
export interface LinkItem {
  name: string;
  detail?: string;
  items: LinkItem[];
}

/** The items of one side, under the side's title. */
export interface LinkSide {
  title?: string;
  items: LinkItem[];
}

/** A line between an item of the left side and an item of the right side, by their names. */
export interface LinkLine {
  left: string;
  right: string;
  /** The first words of the item of the sections the model is drawn from that is written on the line. */
  label?: string;
}

/** Items on the left and on the right, and the lines that join an item of one side to an item of the other. */
export interface LinkModel {
  left: LinkSide;
  right: LinkSide;
  lines: LinkLine[];
}

/**
 * Reads the YAML of a model of links (`links:` with `left`, `right` and `lines`). Throws, listing every mismatch: a key
 * it does not know, a side without items, a name twice on one side, a line whose end names no item of its side, and two
 * lines between the same items.
 */
export function parseLinkModel(source: string, where: string): LinkModel {
  const document: unknown = parse(source);
  const links = isRecord(document) ? document["links"] : undefined;
  const value = record(links, `${where} links`, ["left", "right", "lines"]);
  const left = side(value["left"], `${where} left`);
  const right = side(value["right"], `${where} right`);
  const lines = list(value["lines"], `${where} lines`).map((entry, index) => line(entry, `${where} lines ${index}`));
  const errors = [
    ...twice(names(left.items)).map((name) => `${where} left: ${name} is named twice`),
    ...twice(names(right.items)).map((name) => `${where} right: ${name} is named twice`),
    ...lines.flatMap((found) => [
      ...(names(left.items).includes(found.left) ? [] : [`${where} lines: ${found.left} is not an item of the left`]),
      ...(names(right.items).includes(found.right)
        ? []
        : [`${where} lines: ${found.right} is not an item of the right`]),
    ]),
    ...twice(lines.map((found) => `${found.left} — ${found.right}`)).map((pair) => `${where} lines: ${pair} twice`),
  ];
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return { left, right, lines };
}

/** The names of the items and of the items inside them, in the order written. */
export function names(items: LinkItem[]): string[] {
  return items.flatMap((item) => [item.name, ...names(item.items)]);
}

function side(value: unknown, where: string): LinkSide {
  const entry = record(value, where, ["title", "items"]);
  const items = list(entry["items"], `${where} items`).map((found, index) => item(found, `${where} items ${index}`));
  return entry["title"] === undefined ? { items } : { title: text(entry["title"], `${where} title`), items };
}

function item(value: unknown, where: string): LinkItem {
  if (typeof value === "string") return { name: value, items: [] };
  const entry = record(value, where, ["name", "detail", "items"]);
  const items = entry["items"] === undefined ? [] : list(entry["items"], `${where} items`);
  return {
    name: text(entry["name"], `${where} name`),
    ...(entry["detail"] === undefined ? {} : { detail: text(entry["detail"], `${where} detail`) }),
    items: items.map((found, index) => item(found, `${where} items ${index}`)),
  };
}

function line(value: unknown, where: string): LinkLine {
  const entry = record(value, where, ["left", "right", "label"]);
  return {
    left: text(entry["left"], `${where} left`),
    right: text(entry["right"], `${where} right`),
    ...(entry["label"] === undefined ? {} : { label: text(entry["label"], `${where} label`) }),
  };
}

function record(value: unknown, where: string, keys: string[]): Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !keys.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return value;
}

function list(value: unknown, where: string): unknown[] {
  if (!Array.isArray(value) || value.length === 0) throw new Error(`${where}: not a list with an entry`);
  return value;
}

function twice(values: string[]): string[] {
  return [...new Set(values.filter((value, index) => values.indexOf(value) !== index))];
}
