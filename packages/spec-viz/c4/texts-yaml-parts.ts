import { entries, isRecord, text, textList, textMapping } from "./yaml-values.ts";

/**
 * A page of its own under the page whose texts name it (`<page's path>/<name>`): a document, sections of the
 * specification, the byte tables of sections the page above shows, or drawings of other pages alone. One of
 * `document`, `sections` and `tables`, or `drawings` without them.
 */
export interface ChildTexts {
  /**
   * The document, relative to the directory of the document of the page above (`authentication.md`,
   * `reference/authentication_spec.md`).
   */
  document?: string;
  /**
   * The sections (`<document>#<heading>`, of any depth, with the sections under it), of any document of the
   * specification.
   */
  sections?: string[];
  /** The sections the page above shows whose byte tables, and the bands made of them, this page draws instead. */
  tables?: string[];
  /**
   * The drawings of other pages this page draws instead: models of models/ by their files, and drawings the texts key
   * by an id of the specification.
   */
  drawings?: string[];
  /** The element of the first diagram of the page above that opens this page of `sections`, drawn at its top. */
  element?: string;
  /** The stage of a flow of the page above that opens this page. */
  stage?: StageTexts;
  title: string;
  /**
   * The id of the drawing of the page above after which that page links to this one; none for a document of a
   * `reference/` directory, linked to at the end of that page, and for the page an element of the diagram of the
   * page above opens (the inside of a part of the module, or `element`) or a stage opens (`stage`).
   */
  after?: string;
}

/**
 * A stage of a flow the page above draws: of the sequence diagram or the flowchart `drawing` (its id), a note (by the
 * words its text starts with) or a box (by its id). Exactly one of `note` and `box`.
 */
export type StageTexts = { drawing: string } & ({ note: string } | { box: string });

/** A badge a message of a sequence diagram puts on a participant, shown from that message on (see site/badges.ts). */
export interface BadgeTexts {
  /** The text of the message, as the diagram writes it. */
  after: string;
  /** The name of the participant, as the page draws it (see site/participants.ts). */
  participant: string;
  badge: string;
}

/** What a cell of a row laid side by side holds: an item of the section, a drawing of the page, or a table of the section. */
export type CompareCellTexts = { item: string } | { drawing: string } | { table: string };

/**
 * The items of a section laid in two columns side by side (see site/compare.ts): under the items that start with the
 * titles of `columns`, or as `rows` say for a section without such items. `element` shows them when the reader chooses
 * that element of the page's diagram.
 */
export interface CompareTexts {
  columns: [string, string];
  rows?: { left: CompareCellTexts[]; right: CompareCellTexts[] }[];
  element?: string;
}

/**
 * The titles of the columns of a section that does not give its own, as the page writes the items `MySQL での仕様` and
 * `MineSQL 特有の仕様` of the specification (see site/display-words.ts).
 */
export const defaultColumns: [string, string] = ["MySQL の仕様", "MineSQL の仕様"];

/**
 * A table of models/ drawn as a matrix (see site/matrices.ts): the columns of its cells under the groups they are in,
 * what each value of a cell is, and the rows marked with an item of the specification (by the item's first words).
 */
export interface MatrixTexts {
  title: string;
  groups: Record<string, string[]>;
  values: Record<string, "yes" | "no">;
  marks: Record<string, string>;
}

/**
 * A band among the page's diagrams: the title of a band of models/ (a byte table, or a band diagram), or a byte table
 * of another page placed in a section of this one (`in`) at the part that starts with `at`.
 */
export type BandTexts = string | { in: string; at: string };

/** An item of a section whose two code spans are formulas, shown with the names the item gives them. */
export interface FormulaTexts {
  title: string;
  /** The first words of the item. */
  item: string;
  /** The names of the two formulas, as the item writes them. */
  names: [string, string];
}

export function childTexts(value: unknown, where: string): Record<string, ChildTexts> {
  const keys = ["document", "sections", "tables", "drawings", "element", "stage", "title", "after"];
  return entries(value, where, keys, (entry, at) => {
    const { document, sections, tables, drawings, element, stage, after } = entry;
    const given = [document, sections, tables].filter((shown) => shown !== undefined).length;
    if (given > 1 || (given === 0 && drawings === undefined)) {
      throw new Error(`${at}: give one of document, sections or tables, or drawings alone`);
    }
    if (element !== undefined && sections === undefined) throw new Error(`${at} element: only with sections`);
    if (element !== undefined && stage !== undefined) throw new Error(`${at}: give either element or stage`);
    return {
      ...(document === undefined ? {} : { document: text(document, `${at} document`) }),
      ...(sections === undefined ? {} : { sections: textList(sections, `${at} sections`) }),
      ...(tables === undefined ? {} : { tables: textList(tables, `${at} tables`) }),
      ...(drawings === undefined ? {} : { drawings: textList(drawings, `${at} drawings`) }),
      ...(element === undefined ? {} : { element: text(element, `${at} element`) }),
      ...(stage === undefined ? {} : { stage: stageTexts(stage, `${at} stage`) }),
      title: text(entry["title"], `${at} title`),
      ...(after === undefined ? {} : { after: text(after, `${at} after`) }),
    };
  });
}

function stageTexts(value: unknown, where: string): StageTexts {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  unknownKeys(value, ["drawing", "note", "box"], where);
  const drawing = text(value["drawing"], `${where} drawing`);
  const { note, box } = value;
  if ((note === undefined) === (box === undefined)) throw new Error(`${where}: give one of note or box`);
  return note === undefined
    ? { drawing, box: text(box, `${where} box`) }
    : { drawing, note: text(note, `${where} note`) };
}

export function badgeTexts(value: unknown, where: string): Record<string, BadgeTexts[]> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([id, list]) => {
      if (!Array.isArray(list)) throw new Error(`${where} ${id}: not a list`);
      const badges = list.map((badge, index) => {
        const at = `${where} ${id} ${index}`;
        if (!isRecord(badge)) throw new Error(`${at}: not a mapping`);
        unknownKeys(badge, ["after", "participant", "badge"], at);
        return {
          after: text(badge["after"], `${at} after`),
          participant: text(badge["participant"], `${at} participant`),
          badge: text(badge["badge"], `${at} badge`),
        };
      });
      return [id, badges];
    }),
  );
}

export function compareTexts(value: unknown, where: string): Record<string, CompareTexts> {
  return entries(value ?? {}, where, ["columns", "rows", "element"], (entry, at) => {
    const columns = entry["columns"] === undefined ? defaultColumns : textList(entry["columns"], `${at} columns`);
    const [left, right, ...more] = columns;
    if (left === undefined || right === undefined || more.length > 0) throw new Error(`${at} columns: not two`);
    const { rows, element } = entry;
    return {
      columns: [left, right],
      ...(rows === undefined ? {} : { rows: compareRows(rows, `${at} rows`) }),
      ...(element === undefined ? {} : { element: text(element, `${at} element`) }),
    };
  });
}

function compareRows(value: unknown, where: string): NonNullable<CompareTexts["rows"]> {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((row, index) => {
    const at = `${where} ${index}`;
    if (!isRecord(row)) throw new Error(`${at}: not a mapping`);
    unknownKeys(row, ["left", "right"], at);
    return {
      left: compareCells(row["left"] ?? [], `${at} left`),
      right: compareCells(row["right"] ?? [], `${at} right`),
    };
  });
}

function compareCells(value: unknown, where: string): CompareCellTexts[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((cell, index) => {
    const at = `${where} ${index}`;
    const keys = isRecord(cell) ? Object.keys(cell) : [];
    const [key] = keys;
    if (!isRecord(cell) || keys.length !== 1 || (key !== "item" && key !== "drawing" && key !== "table")) {
      throw new Error(`${at}: give one of item, drawing or table`);
    }
    const words = text(cell[key], `${at} ${key}`);
    return key === "item" ? { item: words } : key === "drawing" ? { drawing: words } : { table: words };
  });
}

export function matrixTexts(value: unknown, where: string): Record<string, MatrixTexts> {
  return entries(value, where, ["title", "groups", "values", "marks"], (entry, at) => {
    const groups = entry["groups"];
    if (!isRecord(groups)) throw new Error(`${at} groups: not a mapping`);
    const values = textMapping(entry["values"], `${at} values`);
    const wrong = Object.entries(values).filter(([, kind]) => kind !== "yes" && kind !== "no");
    if (wrong.length > 0) throw new Error(`${at} values: ${wrong.map(([value]) => value).join(", ")} not yes or no`);
    return {
      title: text(entry["title"], `${at} title`),
      groups: Object.fromEntries(Object.entries(groups).map(([name, list]) => [name, textList(list, `${at} ${name}`)])),
      values: values as Record<string, "yes" | "no">,
      marks: textMapping(entry["marks"], `${at} marks`),
    };
  });
}

export function bandTexts(value: unknown, where: string): Record<string, BandTexts> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  return Object.fromEntries(
    Object.entries(value).map(([id, entry]): [string, BandTexts] => {
      const at = `${where} ${id}`;
      if (typeof entry === "string") return [id, entry];
      const keys = isRecord(entry) ? Object.keys(entry).sort().join(" ") : "";
      if (!isRecord(entry) || keys !== "at in") throw new Error(`${at}: give either a title, or in and at`);
      return [id, { in: text(entry["in"], `${at} in`), at: text(entry["at"], `${at} at`) }];
    }),
  );
}

export function formulaTexts(value: unknown, where: string): Record<string, FormulaTexts> {
  return entries(value, where, ["title", "item", "names"], (entry, at) => {
    const [first, second, ...more] = textList(entry["names"], `${at} names`);
    if (first === undefined || second === undefined || more.length > 0) throw new Error(`${at} names: not two`);
    return {
      title: text(entry["title"], `${at} title`),
      item: text(entry["item"], `${at} item`),
      names: [first, second],
    };
  });
}

function unknownKeys(entry: Record<string, unknown>, keys: string[], where: string): void {
  const unknown = Object.keys(entry).filter((key) => !keys.includes(key));
  if (unknown.length > 0) throw new Error(`${where}: unknown keys ${unknown.join(", ")}`);
}
