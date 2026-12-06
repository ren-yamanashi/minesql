import { parse, stringify } from "yaml";
import type { MainFlowTexts, PageTexts, TableTexts } from "./texts.ts";

const keys = [
  "purpose",
  "elements",
  "relations",
  "titles",
  "journey",
  "mainFlow",
  "layouts",
  "undrawn",
  "flows",
  "sequences",
];

/**
 * A page's texts as YAML: the mappings `elements` and `relations` from ids to texts, and the other keys of PageTexts if
 * it has any.
 */
export function printTexts(texts: PageTexts): string {
  return stringify(texts, { lineWidth: 0 });
}

/** Reads a page's texts; `where` names the file in the errors. A key without a value has no text. */
export function parseTexts(yaml: string, where: string): PageTexts {
  const document: unknown = parse(yaml);
  if (!isRecord(document)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(document).filter((key) => !keys.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const { purpose, titles, journey, mainFlow, layouts, undrawn, flows, sequences } = document;
  return {
    ...(purpose === undefined ? {} : { purpose: text(purpose, `${where} purpose`) }),
    elements: textMapping(document["elements"], `${where} elements`),
    relations: textMapping(document["relations"], `${where} relations`),
    ...(titles === undefined ? {} : { titles: textMapping(titles, `${where} titles`) }),
    ...(journey === undefined ? {} : { journey: textList(journey, `${where} journey`) }),
    ...(mainFlow === undefined ? {} : { mainFlow: mainFlowTexts(mainFlow, `${where} mainFlow`) }),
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

function mainFlowTexts(value: unknown, where: string): MainFlowTexts {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !["id", "heading", "restHeading"].includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return {
    id: text(value["id"], `${where} id`),
    heading: text(value["heading"], `${where} heading`),
    restHeading: text(value["restHeading"], `${where} restHeading`),
  };
}

function textList(value: unknown, where: string): string[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((item, index) => text(item, `${where} ${index}`));
}

function text(value: unknown, where: string): string {
  if (typeof value !== "string") throw new Error(`${where}: not a string`);
  return value;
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
