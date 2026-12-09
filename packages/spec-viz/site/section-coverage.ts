import type { CoverageTexts, SectionCoverage } from "../c4/texts-yaml-coverage.ts";
import { type CoverageSection, documentGroup, type SpecSections } from "../extract/coverage-sections.ts";
import { type SectionPart, sectionParts } from "../extract/section-parts.ts";
import { noteTexts } from "./flows.ts";
import type { SitePage } from "./pages.ts";
import { countParts, type PartCount, partLabel, type PartWays, partWays, unassignedErrors } from "./part-coverage.ts";

/**
 * What a drawing of a page is: a view of the diagrams of the parts, a table, an interval diagram, or a diagram of the
 * kind its mermaid source starts with (`flowchart`, `sequenceDiagram`, `stateDiagram`, `classDiagram`).
 */
export type DrawingKind = string;

/** What a page draws, by the ids `coverage` names it with. */
export interface PageDrawings {
  /** The drawings and tables the page takes from the specification, by their ids. */
  drawn: Map<string, DrawingKind>;
  /** The files of models/ the page draws, with the sections each is drawn from. */
  models: Map<string, string[]>;
  /** The sections the page shows as claims of the logical model with their sources. */
  claims?: Set<string>;
  /**
   * The texts of the parts of the specification the page shows as text (notes, descriptions, limits), as the page
   * writes them (see `shownAs`), each with the way it is shown (`notes`, `intervals`).
   */
  texts: Map<string, string>;
  /**
   * The texts of the parts of the specification the page writes whole as text, as it writes them: those of `texts` but
   * the items its class diagrams read and the items that title the columns of its sections laid side by side (the page
   * writes the columns' titles its texts give), and the items its state diagrams write whole (the items nested in a
   * state's item, the titles of the lists and the events). Of a state's item, the page writes the part after its colon.
   */
  writes: Set<string>;
  /** The texts any page writes in notes from the sections `notesFrom` names, by the section (see notedTexts). */
  noted?: Map<string, Set<string>>;
  /** How the page writes a text of the specification (see site/display-words.ts); as it is when left out. */
  shownAs?: (text: string) => string;
}

/**
 * The drawings, the models, the texts written whole and the noted texts of all the pages: a page's coverage may name
 * a drawing of any page, and may trim or reword a part any page writes as trimmed or reworded: a page writes a text
 * trimmed or reworded wherever it shows it but in a section of its own that neither trims nor rewords it (see
 * site/display-coverage.ts), where it writes the text as it is, so that the part's own text would not tell whether a
 * page writes it edited (see partWays).
 */
export type SiteDrawings = Pick<PageDrawings, "drawn" | "models" | "writes" | "noted">;

/** The drawings, the models and the written texts of the pages, each page's added to those of the pages before it. */
export function siteDrawings(pages: PageDrawings[]): SiteDrawings {
  const noted = new Map<string, Set<string>>();
  for (const [section, texts] of pages.flatMap((page) => [...(page.noted ?? [])])) {
    noted.set(section, new Set([...(noted.get(section) ?? []), ...texts]));
  }
  return {
    drawn: new Map(pages.flatMap((page) => [...page.drawn])),
    models: new Map(pages.flatMap((page) => [...page.models])),
    writes: new Set(pages.flatMap((page) => [...page.writes])),
    noted,
  };
}

/** The section of the specification with the id; undefined when it is no section or a heading only. */
export function findSection(spec: SpecSections, id: string): CoverageSection | undefined {
  const document = id.slice(0, id.indexOf("#"));
  return spec.get(document)?.sections.find((section) => section.id === id);
}

/**
 * The texts of the parts of the other sections `notesFrom` names for a diagram that the page writes in the notes
 * below it, as the page writes them (`shownAs`), by the section: the coverage of any page counts such a part of that
 * section as shown, as the page that names the section may be another.
 */
export function notedTexts(
  page: Pick<SitePage, "flows" | "mainFlow">,
  notesFrom: Record<string, string[]> = {},
  spec: SpecSections,
  shownAs: (text: string) => string = (text) => text,
): Map<string, Set<string>> {
  const groups = [...(page.flows ?? []), ...(page.mainFlow ? [page.mainFlow.group] : [])];
  const noted = new Map<string, Set<string>>();
  for (const [id, others] of Object.entries(notesFrom)) {
    const shown = new Set(groups.flatMap((group) => noteTexts(group.notes?.[id] ?? [])));
    for (const other of others) {
      const section = findSection(spec, other);
      const texts = section ? sectionParts(section).map((part) => shownAs(part.text)) : [];
      noted.set(other, new Set([...(noted.get(other) ?? []), ...texts.filter((text) => shown.has(text))]));
    }
  }
  return noted;
}

/**
 * The mismatches between where a page's texts say it shows each section and what it draws: a section the specification
 * does not have, a drawing or a model the page does not draw (or a model not drawn from that section), a section shown
 * by one that is not in the specification, and claims the page does not show. Then, the parts of each section (see
 * partWays): `read` and `later` that name no part, a drawing `drawn` names that is not of the section, and in a
 * finished document, a part the page neither shows nor leaves for later.
 */
export function coverageErrors(
  coverage: CoverageTexts,
  page: PageDrawings,
  spec: SpecSections,
  where: string,
): string[] {
  return Object.entries(coverage.sections).flatMap(([id, shown]) => {
    const section = findSection(spec, id);
    const at = `${where} coverage ${id}`;
    if (!section) return [`${at}: not a section of the specification with a text of its own`];
    const ways = partWays(section, shown, page, at);
    return [
      ...ways.errors,
      ...(coverage.finished.includes(section.document) ? unassignedErrors(ways, at) : []),
      ...(shown.drawn ?? []).filter((drawn) => !page.drawn.has(drawn)).map((drawn) => `${at}: ${drawn} is not drawn`),
      ...(shown.models ?? []).flatMap((model) => {
        const from = page.models.get(model);
        if (!from) return [`${at}: the model ${model} is not drawn`];
        return from.includes(id) ? [] : [`${at}: the model ${model} is not drawn from this section`];
      }),
      ...(shown.by ?? []).filter((by) => !findSection(spec, by)).map((by) => `${at}: ${by} is not a section`),
      ...(shown.claims && !page.claims?.has(id) ? [`${at}: the page does not show it as claims`] : []),
    ];
  });
}

/** The coverage of every page, keyed by the section: a section two pages name is in `twice`. */
export function mergedCoverage(pages: Record<string, CoverageTexts | undefined>): {
  sections: Map<string, SectionCoverage>;
  finished: string[];
  twice: string[];
} {
  const sections = new Map<string, SectionCoverage>();
  const twice: string[] = [];
  for (const coverage of Object.values(pages)) {
    for (const [id, shown] of Object.entries(coverage?.sections ?? {})) {
      if (sections.has(id)) twice.push(id);
      sections.set(id, shown);
    }
  }
  const finished = Object.values(pages).flatMap((coverage) => coverage?.finished ?? []);
  return { sections, finished, twice };
}

/**
 * The mismatches of the coverage of all the pages: a section two pages name, a section shown by another that no
 * drawing shows (`by` that names a section shown by another, or by none), a finished document the specification does
 * not have, and a section of a finished document no page shows.
 */
export function finishedErrors(pages: Record<string, CoverageTexts | undefined>, spec: SpecSections): string[] {
  const { sections, finished, twice } = mergedCoverage(pages);
  const drawnBy = (id: string) => {
    const shown = sections.get(id);
    return shown !== undefined && shown.by === undefined && shown.later !== true && shown.support !== true;
  };
  return [
    ...twice.map((id) => `coverage: ${id} is named by more than one page`),
    ...[...sections].flatMap(([id, shown]) =>
      (shown.by ?? []).filter((by) => !drawnBy(by)).map((by) => `coverage ${id}: ${by} is not shown by a drawing`),
    ),
    ...finished.flatMap((document) => {
      const found = spec.get(document);
      if (!found) return [`coverage finished: ${document} is not a document of the specification`];
      return found.sections
        .filter((section) => !sections.has(section.id))
        .map((section) => `coverage finished: ${section.id} is not shown`);
    }),
  ];
}

/**
 * How many sections of a group (a module, a part of the storage engine, a document at the root) have a page that shows
 * them, and how many have none; a section the table of support tells as a whole (`support: true`) is counted in neither.
 */
export interface GroupCount {
  group: string;
  covered: number;
  uncovered: number;
  /** The parts of all the group's sections: shown, left for later, told by the table of support, and not assigned. */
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
 * told by it), and the parts of the shown sections left for later, told by the table of support or not assigned.
 * `partsOf` sorts the parts of a section (see partWays).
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
  later: SectionPartLabels[];
  support: SectionPartLabels[];
  unassigned: SectionPartLabels[];
} {
  const { sections } = mergedCoverage(pages);
  const laterSections: string[] = [];
  const supportSections: string[] = [];
  const counts = new Map<string, GroupCount & { ways: PartWays[] }>();
  const uncovered: string[] = [];
  const later: SectionPartLabels[] = [];
  const support: SectionPartLabels[] = [];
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
      count.covered += 1;
      const add = (to: SectionPartLabels[], parts: SectionPart[]) => {
        if (parts.length > 0) to.push({ section: section.id, parts: parts.map(partLabel) });
      };
      add(later, ways.later);
      add(support, ways.support);
      add(unassigned, ways.unassigned);
    }
    counts.set(group, count);
  }
  const groups = [...counts.values()]
    .map(({ ways, ...count }) => ({ ...count, parts: countParts(ways) }))
    .sort((a, b) => a.group.localeCompare(b.group));
  return { groups, uncovered, laterSections, supportSections, later, support, unassigned };
}
