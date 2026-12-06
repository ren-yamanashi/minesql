import { parse } from "yaml";

/** The heading and the hint of a section of a relation's page, and the title of each diagram it draws, keyed by id. */
export interface SectionTexts {
  heading: string;
  hint: string;
  /** Empty shows no title above the diagram. */
  titles: Record<string, string>;
}

/** The texts of a relation's page (`texts/relations/<slug>.yaml`). */
export interface RelationTexts {
  /** The id of the overview's relation whose line opens the page (`client <-> server.conn`). */
  relation: string;
  /** The hint in the page's head. */
  hint: string;
  /** The section of the sequence diagrams: the order the messages are sent in. */
  sequences: SectionTexts;
  /** The section of the classDiagrams: the structure of the messages. */
  classes: SectionTexts;
}

const keys = ["relation", "hint", "sequences", "classes"];
const sectionKeys = ["heading", "hint", "titles"];

/** Reads the texts of a relation's page; `where` names the file in the errors. */
export function parseRelationTexts(yaml: string, where: string): RelationTexts {
  const document = mapping(parse(yaml), where, keys);
  return {
    relation: text(document["relation"], `${where} relation`),
    hint: text(document["hint"], `${where} hint`),
    sequences: section(document["sequences"], `${where} sequences`),
    classes: section(document["classes"], `${where} classes`),
  };
}

function section(value: unknown, where: string): SectionTexts {
  const document = mapping(value, where, sectionKeys);
  const titles = document["titles"] ?? {};
  return {
    heading: text(document["heading"], `${where} heading`),
    hint: text(document["hint"], `${where} hint`),
    titles: Object.fromEntries(
      Object.entries(mapping(titles, `${where} titles`)).map(([id, title]) => [
        id,
        title === null ? "" : text(title, `${where} titles ${id}`),
      ]),
    ),
  };
}

function mapping(value: unknown, where: string, allowed?: string[]): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error(`${where}: not a mapping`);
  const record = value as Record<string, unknown>;
  const unknownKeys = allowed ? Object.keys(record).filter((key) => !allowed.includes(key)) : [];
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return record;
}

function text(value: unknown, where: string): string {
  if (typeof value !== "string") throw new Error(`${where}: not a string`);
  return value;
}
