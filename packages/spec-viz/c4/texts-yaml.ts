import { parse, stringify } from "yaml";
import type { PageTexts, TableTexts } from "./texts.ts";

/**
 * A page's texts as YAML: the mappings `elements` and `relations` from ids to texts, and `layouts`, `undrawn`, `flows`
 * and `sequences` if it has any.
 */
export function printTexts(texts: PageTexts): string {
  return stringify(texts, { lineWidth: 0 });
}

/** Reads a page's texts; `where` names the file in the errors. A key without a value has no text. */
export function parseTexts(yaml: string, where: string): PageTexts {
  const document: unknown = parse(yaml);
  if (!isRecord(document)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(document).filter(
    (key) => !["elements", "relations", "layouts", "undrawn", "flows", "sequences"].includes(key),
  );
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const layouts = document["layouts"];
  const undrawn = document["undrawn"];
  const flows = document["flows"];
  const sequences = document["sequences"];
  return {
    elements: textMapping(document["elements"], `${where} elements`),
    relations: textMapping(document["relations"], `${where} relations`),
    ...(layouts === undefined ? {} : { layouts: tableTexts(layouts, `${where} layouts`) }),
    ...(undrawn === undefined ? {} : { undrawn: textMapping(undrawn, `${where} undrawn`) }),
    ...(flows === undefined ? {} : { flows: textMapping(flows, `${where} flows`) }),
    ...(sequences === undefined ? {} : { sequences: textMapping(sequences, `${where} sequences`) }),
  };
}

function tableTexts(value: unknown, where: string): Record<string, TableTexts> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([id, table]) => {
      if (!isRecord(table)) throw new Error(`${where}: ${id} is not a mapping`);
      const title = table["title"];
      if (typeof title !== "string") throw new Error(`${where}: the title of ${id} is not a string`);
      const opens = table["opens"];
      return [
        id,
        {
          title,
          fields: textMapping(table["fields"], `${where} ${id} fields`),
          ...(opens === undefined ? {} : { opens: textMapping(opens, `${where} ${id} opens`) }),
        },
      ];
    }),
  );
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
