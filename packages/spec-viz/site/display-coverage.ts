import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { sectionParts } from "../extract/section-parts.ts";
import { textEdits, type TextDisplay } from "./display-words.ts";
import { trimParts } from "./part-coverage.ts";
import { findSection } from "./section-coverage.ts";

/** The texts of the parts of the sections a coverage names, those `trim` names and the others apart. */
function sortedTexts(coverage: CoverageTexts | undefined, spec: SpecSections): { trimmed: string[]; kept: string[] } {
  const trimmed: string[] = [];
  const kept: string[] = [];
  for (const [id, shown] of Object.entries(coverage?.sections ?? {})) {
    const section = findSection(spec, id);
    if (!section) continue;
    const named = new Set(trimParts(section, shown).map((part) => part.text));
    for (const part of sectionParts(section)) (named.has(part.text) ? trimmed : kept).push(part.text);
  }
  return { trimmed, kept };
}

/**
 * How each page (keyed by its texts, texts/<page>.yaml) writes the texts of the specification it shows: without their
 * comparison with MySQL the texts of the parts the coverage of any page names in `trim`, and with the site's title
 * words (see textEdits). Two documents can have the same sentence: when one page trims it, a page that shows it as a
 * part of its own section not in `trim` keeps it.
 */
export function pageDisplays(
  pages: Record<string, CoverageTexts | undefined>,
  spec: SpecSections,
): (page: string) => TextDisplay {
  const sorted = new Map(Object.entries(pages).map(([page, coverage]) => [page, sortedTexts(coverage, spec)]));
  const trimmed = new Set([...sorted.values()].flatMap((texts) => texts.trimmed));
  return (page) => {
    const kept = new Set(sorted.get(page)?.kept ?? []);
    return (text) => textEdits(text, trimmed.has(text) && !kept.has(text));
  };
}
