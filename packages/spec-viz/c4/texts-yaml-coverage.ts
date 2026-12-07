import { entries, isRecord, textList } from "./yaml-values.ts";

/**
 * Where the page shows a section of the specification (`<document>#<heading>`). `drawn` and `models` may go together;
 * `by` and `references` stand alone, and so does `later: true`, which leaves the whole section for later.
 */
export interface SectionCoverage {
  /** The ids of the drawings and tables the page takes from the section. */
  drawn?: string[];
  /** The files of models/ the page draws from the section's text (`connection/tls.md`). */
  models?: string[];
  /** The sections whose drawings show this one. */
  by?: string[];
  /** The section is the page's list of references. */
  references?: true;
  /**
   * The first words of the section's parts (items, paragraphs, headings) the drawings show, where the page does not
   * take them as its text (a note, a description, a name of a limit).
   */
  read?: string[];
  /** The first words of the section's parts the page does not show yet; true for every part of it. */
  later?: string[] | true;
}

/** The sections a page shows, and the documents every section of which it shows (`finished`). */
export interface CoverageTexts {
  finished: string[];
  sections: Record<string, SectionCoverage>;
}

const listKeys = ["drawn", "models", "by", "read", "later"] as const;

export function coverageTexts(value: unknown, where: string): CoverageTexts {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => key !== "finished" && key !== "sections");
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const finished = value["finished"];
  return {
    finished: finished === undefined ? [] : textList(finished, `${where} finished`),
    sections: entries(value["sections"] ?? {}, `${where} sections`, [...listKeys, "references"], sectionCoverage),
  };
}

function sectionCoverage(entry: Record<string, unknown>, at: string): SectionCoverage {
  if (entry["later"] === true) {
    if (Object.keys(entry).length > 1) throw new Error(`${at}: later: true stands alone`);
    return { later: true };
  }
  const references = entry["references"];
  if (references !== undefined && references !== true) throw new Error(`${at} references: not true`);
  const lists = Object.fromEntries(
    listKeys.flatMap((key) => {
      if (entry[key] === undefined) return [];
      const list = textList(entry[key], `${at} ${key}`);
      if (list.length === 0) throw new Error(`${at} ${key}: an empty list`);
      return [[key, list]];
    }),
  ) as Omit<SectionCoverage, "references">;
  const coverage: SectionCoverage = { ...lists, ...(references ? { references } : {}) };
  const ways = [coverage.drawn ?? coverage.models, coverage.by, coverage.references].filter(Boolean).length;
  if (ways !== 1) throw new Error(`${at}: give drawn or models, by, or references`);
  return coverage;
}
