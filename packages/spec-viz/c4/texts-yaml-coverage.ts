import { entries, isRecord, textList } from "./yaml-values.ts";

/**
 * Where the page shows a section of the specification (`<document>#<heading>`). `drawn` and `models` may go together;
 * `by`, `references` and `claims` stand alone, and so do `later: true`, which leaves the whole section for later, and
 * `support: true`, which leaves the whole section to the table of support.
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
  /** The page shows the section's claims of the logical model with their sources as it reads them (see extract/claims.ts). */
  claims?: true;
  /**
   * The first words of the section's parts (items, paragraphs, headings) the drawings show, where the page does not
   * take them as its text (a note, a description, a name of a limit).
   */
  read?: string[];
  /** The first words of the section's parts the page does not show yet; true for every part of it. */
  later?: string[] | true;
  /**
   * The first words of the section's parts the table of support of the page's module tells, which no page shows; true
   * for every part of it.
   */
  support?: string[] | true;
  /**
   * The first words of the section's parts the page shows without their comparison with MySQL (see
   * site/display-words.ts), shown by the other keys.
   */
  trim?: string[];
}

/** The sections a page shows, and the documents every section of which it shows (`finished`). */
export interface CoverageTexts {
  finished: string[];
  sections: Record<string, SectionCoverage>;
}

const listKeys = ["drawn", "models", "by", "read", "later", "support", "trim"] as const;
const wholeKeys = ["later", "support"] as const;
const trueKeys = ["references", "claims"] as const;

export function coverageTexts(value: unknown, where: string): CoverageTexts {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => key !== "finished" && key !== "sections");
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const finished = value["finished"];
  return {
    finished: finished === undefined ? [] : textList(finished, `${where} finished`),
    sections: entries(value["sections"] ?? {}, `${where} sections`, [...listKeys, ...trueKeys], sectionCoverage),
  };
}

function sectionCoverage(entry: Record<string, unknown>, at: string): SectionCoverage {
  for (const key of wholeKeys) {
    if (entry[key] !== true) continue;
    if (Object.keys(entry).length > 1) throw new Error(`${at}: ${key}: true stands alone`);
    return key === "later" ? { later: true } : { support: true };
  }
  for (const key of trueKeys) {
    if (entry[key] !== undefined && entry[key] !== true) throw new Error(`${at} ${key}: not true`);
  }
  const lists = Object.fromEntries(
    listKeys.flatMap((key) => {
      if (entry[key] === undefined) return [];
      const list = textList(entry[key], `${at} ${key}`);
      if (list.length === 0) throw new Error(`${at} ${key}: an empty list`);
      return [[key, list]];
    }),
  ) as Omit<SectionCoverage, (typeof trueKeys)[number]>;
  const marks = Object.fromEntries(trueKeys.flatMap((key) => (entry[key] === true ? [[key, true]] : [])));
  const coverage: SectionCoverage = { ...lists, ...marks };
  const ways = [coverage.drawn ?? coverage.models, coverage.by, coverage.references, coverage.claims];
  if (ways.filter(Boolean).length !== 1) throw new Error(`${at}: give drawn or models, by, references, or claims`);
  return coverage;
}
