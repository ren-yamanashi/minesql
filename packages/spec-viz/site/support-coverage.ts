import type { CoverageTexts, SectionCoverage } from "../c4/texts-yaml-coverage.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import type { SectionPart } from "../extract/section-parts.ts";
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

/**
 * Where a page (keyed by its texts) still shows a part left to the table of support: as a text it shows as written
 * (`texts`, the way named), as a table or a diagram it draws, or as a part of a section it shows as written (`prose`).
 * The drawings the section's coverage names in `drawn` are left out: partWays finds those.
 */
export function supportShownErrors(supported: SupportedPart[], pages: Record<string, PageDrawings>): string[] {
  return Object.entries(pages).flatMap(([where, drawings]) =>
    supported.flatMap(({ page, section, coverage, part }) => {
      const at = `${page} coverage ${section} support: ${partLabel(part)} is shown by`;
      const on = where === page ? "" : ` on ${where}`;
      const named = (id: string) => (coverage.drawn ?? []).includes(id);
      const kind = part.kind === "table" ? "table" : part.diagram;
      const way = isDrawing(part) ? undefined : drawings.texts.get(part.text);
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
