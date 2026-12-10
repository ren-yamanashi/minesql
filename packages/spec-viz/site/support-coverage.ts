import type { CoverageTexts, SectionCoverage } from "../c4/texts-yaml-coverage.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { type SectionPart, sectionParts } from "../extract/section-parts.ts";
import { partLabel, supportParts } from "./part-coverage.ts";
import { findSection, type PageDrawings } from "./section-coverage.ts";

/** A part of a section that `support` in the coverage of a page's texts leaves to the table of support. */
export interface SupportedPart {
  /** The page whose texts name the section (texts/<page>.yaml). */
  page: string;
  section: string;
  coverage: SectionCoverage;
  part: SectionPart;
}

/** The parts of the sections the coverage of every page (keyed by its texts) leaves to the table of support. */
export function supportedParts(pages: Record<string, CoverageTexts | undefined>, spec: SpecSections): SupportedPart[] {
  return Object.entries(pages).flatMap(([page, coverage]) =>
    Object.entries(coverage?.sections ?? {}).flatMap(([id, shown]) => {
      const section = shown.support === undefined ? undefined : findSection(spec, id);
      if (!section) return [];
      return supportParts(section, shown).map((part) => ({ page, section: id, coverage: shown, part }));
    }),
  );
}

const isDrawing = (part: SectionPart) => part.kind === "table" || part.kind === "diagram";

/** The texts of the parts left to the table of support that no page shows: those of all but the tables and the diagrams. */
export function hiddenTexts(supported: SupportedPart[]): Set<string> {
  return new Set(supported.flatMap(({ part }) => (isDrawing(part) ? [] : [part.text])));
}

/** The keys of the texts that title the diagrams of the specification a page leaves out, by their kinds. */
const titledKinds: Record<string, string> = {
  flowchart: "flows",
  sequenceDiagram: "sequences",
  stateDiagram: "states",
};

/**
 * The diagrams of the specification left to the table of support, which no page draws: the flowcharts, the sequence
 * diagrams and the state diagrams, each as `<kind> <id>` with the kind as the key of the texts that title it.
 */
export function supportedDiagrams(supported: SupportedPart[]): string[] {
  return supported.flatMap(({ part }) => {
    const kind = part.kind === "diagram" ? titledKinds[part.diagram ?? ""] : undefined;
    return kind === undefined ? [] : [`${kind} ${part.text}`];
  });
}

/**
 * The texts of the parts of the sections a page's coverage names, but the tables, the diagrams and the parts it leaves
 * to the table of support. Two documents can have the same sentence: when one page leaves it to the table of support,
 * a page that shows it as a part of its own section keeps it.
 */
export function ownTexts(coverage: CoverageTexts | undefined, spec: SpecSections): Set<string> {
  return new Set(
    Object.entries(coverage?.sections ?? {}).flatMap(([id, shown]) => {
      const section = findSection(spec, id);
      if (!section) return [];
      const supported = new Set(supportParts(section, shown).map((part) => part.text));
      return sectionParts(section).flatMap((part) => (isDrawing(part) || supported.has(part.text) ? [] : [part.text]));
    }),
  );
}

/**
 * Where a page (keyed by its texts) still shows a part left to the table of support: as a text it shows (`texts`, as
 * the page writes the part, the way named), as a table or a diagram it draws, or as a part of a section it shows as
 * written (`prose`). The drawings the section's coverage names in `drawn` are left out: partWays finds those. So are the
 * texts a page shows as parts of its own sections (`owned`, keyed as `pages`; see ownTexts).
 */
export function supportShownErrors(
  supported: SupportedPart[],
  pages: Record<string, PageDrawings>,
  owned: Record<string, ReadonlySet<string>> = {},
): string[] {
  return Object.entries(pages).flatMap(([where, drawings]) =>
    supported.flatMap(({ page, section, coverage, part }) => {
      const at = `${page} coverage ${section} support: ${partLabel(part)} is shown by`;
      const on = where === page ? "" : ` on ${where}`;
      const named = (id: string) => (coverage.drawn ?? []).includes(id);
      const kind = part.kind === "table" ? "table" : part.diagram;
      const shownAs = drawings.shownAs?.(part.text) ?? part.text;
      const way = isDrawing(part) || owned[where]?.has(part.text) ? undefined : drawings.texts.get(shownAs);
      return [
        ...(way === undefined ? [] : [`${at} ${way}${on}`]),
        ...(isDrawing(part) && !named(part.text) && drawings.drawn.get(part.text) === kind
          ? [`${at} ${kind} ${part.text}${on}`]
          : []),
        ...(!named(section) && drawings.drawn.get(section) === "prose" ? [`${at} prose ${section}${on}`] : []),
      ];
    }),
  );
}

/**
 * The sections of a page whose coverage uses `support` when the page's module has no table of support (`hasTable`
 * tells by the page's texts, texts/<page>.yaml).
 */
export function unsupportedPageErrors(
  pages: Record<string, CoverageTexts | undefined>,
  hasTable: (page: string) => boolean,
): string[] {
  return Object.entries(pages).flatMap(([page, coverage]) =>
    hasTable(page)
      ? []
      : Object.entries(coverage?.sections ?? {})
          .filter(([, shown]) => shown.support !== undefined)
          .map(([id]) => `${page} coverage ${id} support: the page's module has no table of support`),
  );
}
