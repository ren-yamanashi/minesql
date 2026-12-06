import { parse, stringify } from "yaml";
import type { PageTexts } from "./texts.ts";

/** A page's texts as YAML: the mappings `elements` and `relations` from ids to texts. */
export function printTexts(texts: PageTexts): string {
  return stringify(texts, { lineWidth: 0 });
}

/** Reads a page's texts; `where` names the file in the errors. A key without a value has no text. */
export function parseTexts(yaml: string, where: string): PageTexts {
  const document: unknown = parse(yaml);
  if (!isRecord(document)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(document).filter((key) => key !== "elements" && key !== "relations");
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return {
    elements: textMapping(document["elements"], `${where} elements`),
    relations: textMapping(document["relations"], `${where} relations`),
  };
}

function textMapping(value: unknown, where: string): Record<string, string> {
  if (value === undefined || value === null) return {};
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([key, text]) => {
      if (text === null) return [key, ""];
      if (typeof text !== "string") throw new Error(`${where}: the text of ${key} is not a string`);
      return [key, text];
    }),
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
