import { parse } from "yaml";

/** A section of the specification the page shows, by its id (`<document>#<heading>`), under a heading of the page. */
export interface ShownTexts {
  section: string;
  /** The heading the page shows above it; the specification's heading when undefined. */
  heading?: string;
  /** The section each message of its sequence diagram opens, keyed by the message's name. */
  messages?: Record<string, string>;
}

/** The texts of a relation's page (`texts/relations/<slug>.yaml`), in the order the page shows them. */
export interface RelationTexts {
  /** The id of the overview's relation whose line opens the page (`client <-> server.conn`). */
  relation: string;
  /** What the page wants the reader to understand, at its top. */
  purpose: string;
  /** Why the relation is what it is: the features, then a comparison table, a row for each subsection of a section. */
  why: {
    heading: string;
    features: string;
    comparison: { section: string; columns: string[]; rows: Record<string, string[]> };
  };
  /**
   * Where the relation is in the whole: a map of the relation's ends with the element of the overview that stands for
   * the rest of the way (`rest`), its caption, then the section of the layers.
   */
  journey: { heading: string; map: string; rest: { element: string; title: string }; layers: ShownTexts };
  /** What is inside: the main flow played on a stage, with what each step of it says, then the frame. */
  inside: {
    heading: string;
    flow: {
      heading: string;
      hint: string;
      section: string;
      /** What each subsection of the section says, keyed by its heading: shown while the stage is at its note. */
      steps: Record<string, string>;
      /**
       * The step that leads on to another section's stage, and the texts of the buttons there and back; no step has
       * the buttons when undefined.
       */
      next?: { step: string; section: string; go: string; back: string };
    };
    frame: { heading: string; section: string; beside: string };
  };
  /** The details: sections of the specification, the classDiagrams of the reference, then the notes at the end. */
  details: {
    heading: string;
    sections: ShownTexts[];
    classes: { heading: string; hint: string; titles: Record<string, string> };
    notes: ShownTexts;
  };
  /** The title of each sequence diagram's stage, keyed by its id; empty shows none. */
  sequences: Record<string, string>;
  /** The title of each model of ranges of models/ the page draws (see site/ranges.ts), keyed by its file. */
  ranges?: Record<string, string>;
  /** The sections the page does not show, with why, keyed by their ids. */
  unshown: Record<string, string>;
}

/** Reads the texts of a relation's page; `where` names the file in the errors. */
export function parseRelationTexts(yaml: string, where: string): RelationTexts {
  const keys = ["relation", "purpose", "why", "journey", "inside", "details", "sequences", "ranges", "unshown"];
  const document = mapping(parse(yaml), where, keys);
  const at = (path: string) => `${where} ${path}`;
  const why = mapping(document["why"], at("why"), ["heading", "features", "comparison"]);
  const comparison = mapping(why["comparison"], at("why comparison"), ["section", "columns", "rows"]);
  const journey = mapping(document["journey"], at("journey"), ["heading", "map", "rest", "layers"]);
  const rest = mapping(journey["rest"], at("journey rest"), ["element", "title"]);
  const inside = mapping(document["inside"], at("inside"), ["heading", "flow", "frame"]);
  const flow = mapping(inside["flow"], at("inside flow"), ["heading", "hint", "section", "steps", "next"]);
  const frame = mapping(inside["frame"], at("inside frame"), ["heading", "section", "beside"]);
  const details = mapping(document["details"], at("details"), ["heading", "sections", "classes", "notes"]);
  const classes = mapping(details["classes"], at("details classes"), ["heading", "hint", "titles"]);
  const sections = details["sections"];
  if (!Array.isArray(sections)) throw new Error(`${at("details sections")}: not a list`);
  return {
    relation: text(document["relation"], at("relation")),
    purpose: text(document["purpose"], at("purpose")),
    why: {
      heading: text(why["heading"], at("why heading")),
      features: text(why["features"], at("why features")),
      comparison: {
        section: text(comparison["section"], at("why comparison section")),
        columns: texts(comparison["columns"], at("why comparison columns")),
        rows: Object.fromEntries(
          Object.entries(mapping(comparison["rows"], at("why comparison rows"))).map(([name, cells]) => [
            name,
            texts(cells, at(`why comparison rows ${name}`)),
          ]),
        ),
      },
    },
    journey: {
      heading: text(journey["heading"], at("journey heading")),
      map: text(journey["map"], at("journey map")),
      rest: {
        element: text(rest["element"], at("journey rest element")),
        title: text(rest["title"], at("journey rest title")),
      },
      layers: shown(journey["layers"], at("journey layers")),
    },
    inside: {
      heading: text(inside["heading"], at("inside heading")),
      flow: {
        heading: text(flow["heading"], at("inside flow heading")),
        hint: text(flow["hint"], at("inside flow hint")),
        section: text(flow["section"], at("inside flow section")),
        steps: record(flow["steps"], at("inside flow steps")),
        ...(flow["next"] === undefined ? {} : { next: nextOf(flow["next"], at("inside flow next")) }),
      },
      frame: {
        heading: text(frame["heading"], at("inside frame heading")),
        section: text(frame["section"], at("inside frame section")),
        beside: text(frame["beside"], at("inside frame beside")),
      },
    },
    details: {
      heading: text(details["heading"], at("details heading")),
      sections: sections.map((entry, index) => shown(entry, at(`details sections ${index}`))),
      classes: {
        heading: text(classes["heading"], at("details classes heading")),
        hint: text(classes["hint"], at("details classes hint")),
        titles: titles(classes["titles"], at("details classes titles")),
      },
      notes: shown(details["notes"], at("details notes")),
    },
    sequences: titles(document["sequences"], at("sequences")),
    ...(document["ranges"] === undefined ? {} : { ranges: titles(document["ranges"], at("ranges")) }),
    unshown: record(document["unshown"] ?? {}, at("unshown")),
  };
}

function nextOf(value: unknown, where: string): NonNullable<RelationTexts["inside"]["flow"]["next"]> {
  const next = mapping(value, where, ["step", "section", "go", "back"]);
  return {
    step: text(next["step"], `${where} step`),
    section: text(next["section"], `${where} section`),
    go: text(next["go"], `${where} go`),
    back: text(next["back"], `${where} back`),
  };
}

function shown(value: unknown, where: string): ShownTexts {
  const entry = mapping(value, where, ["section", "heading", "messages"]);
  return {
    section: text(entry["section"], `${where} section`),
    ...(entry["heading"] === undefined ? {} : { heading: text(entry["heading"], `${where} heading`) }),
    ...(entry["messages"] === undefined ? {} : { messages: record(entry["messages"], `${where} messages`) }),
  };
}

/** A mapping of texts in which a key without a value is an empty text. */
function titles(value: unknown, where: string): Record<string, string> {
  return Object.fromEntries(
    Object.entries(mapping(value ?? {}, where)).map(([id, title]) => [
      id,
      title === null ? "" : text(title, `${where} ${id}`),
    ]),
  );
}

function record(value: unknown, where: string): Record<string, string> {
  return Object.fromEntries(
    Object.entries(mapping(value, where)).map(([key, entry]) => [key, text(entry, `${where} ${key}`)]),
  );
}

function mapping(value: unknown, where: string, allowed?: string[]): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error(`${where}: not a mapping`);
  const entries = value as Record<string, unknown>;
  const unknownKeys = allowed ? Object.keys(entries).filter((key) => !allowed.includes(key)) : [];
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return entries;
}

function texts(value: unknown, where: string): string[] {
  if (!Array.isArray(value)) throw new Error(`${where}: not a list`);
  return value.map((entry, index) => text(entry, `${where} ${index}`));
}

function text(value: unknown, where: string): string {
  if (typeof value !== "string") throw new Error(`${where}: not a string`);
  return value;
}
