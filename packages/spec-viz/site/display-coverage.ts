import type { CoverageTexts, Rewording } from "../c4/texts-yaml-coverage.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { type SectionPart, sectionParts } from "../extract/section-parts.ts";
import { rewordedEdits, textEdits, type TextDisplay } from "./display-words.ts";
import { partLabel, rewordParts, trimParts } from "./part-coverage.ts";
import { findSection } from "./section-coverage.ts";

/** How the page writes a part without its comparison with MySQL: trimmed, or with its rewordings made. */
type Cut = "trim" | Rewording[];

/** A part a section of a page's coverage names in `trim` or `reword`, with how the page writes it. */
interface CutPart {
  page: string;
  section: string;
  part: SectionPart;
  cut: Cut;
}

/**
 * The parts of the sections the coverage of a page names: those `trim` or `reword` names with how the page writes them,
 * and the texts of the others.
 */
function sortedParts(
  page: string,
  coverage: CoverageTexts | undefined,
  spec: SpecSections,
): { cut: CutPart[]; kept: string[] } {
  const cut: CutPart[] = [];
  const kept: string[] = [];
  for (const [id, shown] of Object.entries(coverage?.sections ?? {})) {
    const section = findSection(spec, id);
    if (!section) continue;
    const named = new Map<string, Cut>([
      ...trimParts(section, shown).map((part): [string, Cut] => [part.text, "trim"]),
      ...rewordParts(section, shown).map(({ part, rewordings }): [string, Cut] => [part.text, rewordings]),
    ]);
    for (const part of sectionParts(section)) {
      const own = named.get(part.text);
      if (own) cut.push({ page, section: id, part, cut: own });
      else kept.push(part.text);
    }
  }
  return { cut, kept };
}

const sortedPages = (pages: Record<string, CoverageTexts | undefined>, spec: SpecSections) =>
  new Map(Object.entries(pages).map(([page, coverage]) => [page, sortedParts(page, coverage, spec)]));

/**
 * How each page (keyed by its texts, texts/<page>.yaml) writes the texts of the specification it shows: without their
 * comparison with MySQL the texts of the parts the coverage of any page names in `trim` or `reword`, and with the
 * site's title words (see textEdits and rewordedEdits). Two documents can have the same sentence: when one page trims
 * or rewords it, a page that shows it as a part of its own section in neither `trim` nor `reword` keeps it.
 */
export function pageDisplays(
  pages: Record<string, CoverageTexts | undefined>,
  spec: SpecSections,
): (page: string) => TextDisplay {
  const sorted = sortedPages(pages, spec);
  const cuts = new Map([...sorted.values()].flatMap((parts) => parts.cut).map(({ part, cut }) => [part.text, cut]));
  return (page) => {
    const kept = new Set(sorted.get(page)?.kept ?? []);
    return (text) => {
      const cut = kept.has(text) ? undefined : cuts.get(text);
      return cut === undefined || cut === "trim" ? textEdits(text, cut === "trim") : rewordedEdits(text, cut);
    };
  };
}

/**
 * The texts that two sections cut in two ways (in `trim` and in `reword`, or in `reword` with two lists of rewordings):
 * a page writes a text one way wherever it shows it.
 */
export function cutErrors(pages: Record<string, CoverageTexts | undefined>, spec: SpecSections): string[] {
  const first = new Map<string, CutPart>();
  return [...sortedPages(pages, spec).values()].flatMap(({ cut }) =>
    cut.flatMap((one) => {
      const other = first.get(one.part.text);
      if (!other) first.set(one.part.text, one);
      if (!other || JSON.stringify(other.cut) === JSON.stringify(one.cut)) return [];
      const where = `${other.page} coverage ${other.section}`;
      return [
        `${one.page} coverage ${one.section}: ${partLabel(one.part)} is trimmed or reworded otherwise in ${where}`,
      ];
    }),
  );
}
