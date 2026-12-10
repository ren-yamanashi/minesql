import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import { type CoverageSection, documentGroup, type SpecSections } from "../extract/coverage-sections.ts";
import type { SectionPart } from "../extract/section-parts.ts";
import { countParts, type PartCount, partLabel, type PartWays } from "./part-coverage.ts";
import { mergedCoverage } from "./section-coverage.ts";

/**
 * How many sections of a group (a module, a part of the storage engine, a document at the root) have a page that shows
 * them, and how many have none; a section the table of support tells as a whole (`support: true`) or the site shows on
 * no page as a whole (`omit: true`) is counted in neither.
 */
export interface GroupCount {
  group: string;
  covered: number;
  uncovered: number;
  /**
   * The parts of all the group's sections: shown, left for later, told by the table of support, shown on no page as
   * the site decided (`omit`), and not assigned.
   */
  parts: PartCount;
}

/** The parts of a section, each named as a report names it (see partLabel). */
export interface SectionPartLabels {
  section: string;
  parts: string[];
}

/**
 * The counts by group, the sections no page shows, the sections a page leaves for later as a whole (counted as not
 * shown, their parts as left for later), the sections the table of support tells as a whole (their parts counted as
 * told by it), the sections the site shows on no page as a whole (their parts counted as omitted), and the parts of the
 * shown sections left for later, told by the table of support, omitted or not assigned. `partsOf` sorts the parts of a
 * section (see partWays).
 */
export function coverageReport(
  pages: Record<string, CoverageTexts | undefined>,
  spec: SpecSections,
  partsOf: (section: CoverageSection) => PartWays,
): {
  groups: GroupCount[];
  uncovered: string[];
  laterSections: string[];
  supportSections: string[];
  omitSections: string[];
  later: SectionPartLabels[];
  support: SectionPartLabels[];
  omit: SectionPartLabels[];
  unassigned: SectionPartLabels[];
} {
  const { sections } = mergedCoverage(pages);
  const laterSections: string[] = [];
  const supportSections: string[] = [];
  const omitSections: string[] = [];
  const counts = new Map<string, GroupCount & { ways: PartWays[] }>();
  const uncovered: string[] = [];
  const later: SectionPartLabels[] = [];
  const support: SectionPartLabels[] = [];
  const omit: SectionPartLabels[] = [];
  const unassigned: SectionPartLabels[] = [];
  for (const [document, { sections: found }] of spec) {
    const group = documentGroup(document);
    const count = counts.get(group) ?? { group, covered: 0, uncovered: 0, parts: countParts([]), ways: [] };
    for (const section of found) {
      const ways = partsOf(section);
      count.ways.push(ways);
      const shown = sections.get(section.id);
      if (!shown) {
        count.uncovered += 1;
        uncovered.push(section.id);
        continue;
      }
      if (shown.later === true) {
        count.uncovered += 1;
        laterSections.push(section.id);
        continue;
      }
      if (shown.support === true) {
        supportSections.push(section.id);
        continue;
      }
      if (shown.omit === true) {
        omitSections.push(section.id);
        continue;
      }
      count.covered += 1;
      const add = (to: SectionPartLabels[], parts: SectionPart[]) => {
        if (parts.length > 0) to.push({ section: section.id, parts: parts.map(partLabel) });
      };
      add(later, ways.later);
      add(support, ways.support);
      add(omit, ways.omit);
      add(unassigned, ways.unassigned);
    }
    counts.set(group, count);
  }
  const groups = [...counts.values()]
    .map(({ ways, ...count }) => ({ ...count, parts: countParts(ways) }))
    .sort((a, b) => a.group.localeCompare(b.group));
  return { groups, uncovered, laterSections, supportSections, omitSections, later, support, omit, unassigned };
}
