import type { PageTexts } from "../c4/texts.ts";
import type { C4View } from "../c4/types.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { type DocumentLines, modelLine } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { partNamed, sectionParts } from "../extract/section-parts.ts";
import { type PageChooser, type PageCompare, pageCompare } from "../site/compare.ts";
import { noteTexts, type PageFlowGroup, type PageNote } from "../site/flows.ts";
import { type PageFormula, pageFormula } from "../site/formulas.ts";
import type { LayoutTable } from "../site/layouts.ts";
import { pageModelTables } from "../site/model-tables.ts";
import { diagramNotes } from "../site/models.ts";
import { findSection } from "../site/section-coverage.ts";
import type { DetailDrawings } from "./page-drawings.ts";

/** The sections a byte table of another page the texts place on the page is placed in, keyed by the table's id. */
export function borrowedSources(texts: PageTexts | undefined): Record<string, string[]> {
  return Object.fromEntries(
    Object.entries(texts?.bands ?? {}).flatMap(([id, band]) => (typeof band === "string" ? [] : [[id, [band.in]]])),
  );
}

/**
 * The texts of the notes the pages write below the drawings they take (`taken`, see takenSources), keyed by each
 * section such a drawing is drawn from. The notes are read as the page that takes the drawing reads them (`unshown`:
 * the sections of the models' `unshownFrom`, see diagramNotes).
 */
export function takenNotes(
  taken: Map<string, Record<string, string[]>>,
  texts: Record<string, PageTexts>,
  models: ModelDiagram[],
  spec: SpecSections,
  unshown: SpecSections = new Map(),
): Record<string, string[]> {
  const found: Record<string, string[]> = {};
  for (const [page, sources] of taken) {
    const keyed = <T>(all: Record<string, T> | undefined) =>
      Object.fromEntries(Object.entries(all ?? {}).filter(([id]) => sources[id] !== undefined));
    const own = texts[page];
    const notesFrom = keyed(own?.notesFrom);
    const notes = diagramNotes(keyed(own?.notes), models, spec, page, borrowedSources(own), notesFrom, unshown);
    for (const [id, shown] of Object.entries(notes)) {
      for (const section of sources[id] ?? []) found[section] = [...(found[section] ?? []), ...noteTexts(shown)];
    }
  }
  return found;
}

/** The ids of the drawings of the flow groups, those of the specification and of models/ and the page's byte tables. */
function flowDrawingIds(groups: PageFlowGroup[]): string[] {
  return groups.flatMap((group) => [
    ...group.flows.map((flow) => flow.id),
    ...(group.sequences ?? []).map((sequence) => sequence.id),
    ...(group.states ?? []).map((state) => state.id),
    ...(group.choices ?? []).map((table) => table.id),
    ...(group.intervals ?? []).map((interval) => interval.id),
    ...[group.links, group.ranges, group.timelines, group.trees, group.scenarios, group.bands, group.byteBands].flatMap(
      (drawn) => (drawn ?? []).map((drawing) => drawing.id),
    ),
  ]);
}

interface DetailSources {
  texts: PageTexts | undefined;
  /** The page's models. */
  models: ModelDiagram[];
  spec: SpecSections;
  documents: DocumentLines[];
  /** Whether the page draws from the section (see PageScope): a formula, a comparison or a band is drawn in one. */
  drawsFrom: (section: string) => boolean;
  flows: PageFlowGroup[];
  notes: Record<string, PageNote[]>;
  /** The texts of the notes other pages write below the drawings they take, by the section (see takenNotes). */
  taken?: Record<string, string[]>;
  /** The views of the page; the reader may choose the elements of the first one. */
  views: C4View[];
  elementTitle: (fqn: string) => string | undefined;
  borrow: (id: string) => LayoutTable | undefined;
  where: string;
}

/**
 * The page's matrices, byte tables drawn as bands and formulas, its sections laid in two columns among its drawings, and those laid out
 * under its diagram when the reader chooses an element of it. A section laid in columns leaves out the parts its
 * coverage reads as shown by the drawings and the items shown below a drawing of the page or below a drawing of the
 * section another page takes. Throws, listing every mismatch (a
 * formula, a comparison or a band in a section the page does not draw from among them).
 */
export function detailDrawings(sources: DetailSources): { details: DetailDrawings; chooser?: PageChooser } {
  const { texts, spec, documents, drawsFrom, where } = sources;
  const offset = (document: string) => documents.find((candidate) => candidate.document === document)?.offset ?? 0;
  const modelAt = (model: ModelDiagram) => {
    const section = findSection(spec, model.from[0] ?? "");
    return modelLine(model, section && { ...section, at: offset(section.document) + section.line }, documents);
  };
  const { matrices, bands } = pageModelTables(
    sources.models,
    texts ?? {},
    spec,
    { offset, at: modelAt, drawsFrom },
    sources.borrow,
    where,
  );
  const errors: string[] = [];
  const drawnSection = (id: string) => (drawsFrom(id) ? findSection(spec, id) : undefined);
  const outside = "not a section of the page's documents";
  const formulas = Object.entries(texts?.formulas ?? {}).flatMap(([id, own]): PageFormula[] => {
    const section = drawnSection(id);
    const made = section ? pageFormula(section, own, offset(section.document)) : { errors: [outside] };
    if ("errors" in made) errors.push(...made.errors.map((error) => `${where} formulas ${id}: ${error}`));
    return "errors" in made ? [] : [made];
  });
  const drawings = new Set([
    ...flowDrawingIds(sources.flows),
    // The page's first view is drawn at its top, never in a cell.
    ...sources.views.slice(1).map((view) => view.id),
    ...sources.models.filter((model) => model.kind === "classDiagram").map((model) => model.id),
    ...[...matrices, ...bands, ...formulas].map((drawing) => drawing.id),
  ]);
  const noted = new Set(Object.values(sources.notes).flatMap(noteTexts));
  const compares: PageCompare[] = [];
  const options: PageChooser["options"] = [];
  for (const [id, own] of Object.entries(texts?.compare ?? {})) {
    const section = drawnSection(id);
    if (!section) {
      errors.push(`${where} compare ${id}: ${outside}`);
      continue;
    }
    const parts = sectionParts(section);
    const read = texts?.coverage?.sections[id]?.read ?? [];
    const fromTaken = sources.taken?.[id] ?? [];
    const omitted = new Set([...noted, ...fromTaken, ...read.flatMap((words) => partNamed(parts, words)?.text ?? [])]);
    const made = pageCompare(section, own, omitted, offset(section.document), drawings);
    if ("errors" in made) {
      errors.push(...made.errors.map((error) => `${where} compare ${id}: ${error}`));
      continue;
    }
    if (own.element === undefined) {
      compares.push(made);
      continue;
    }
    // The reader chooses among the elements of the page's first view only, the diagram drawn at its top.
    const drawn = sources.views[0]?.include.some((entry) => entry.fqn === own.element) ?? false;
    const title = sources.elementTitle(own.element);
    if (drawn && title !== undefined) options.push({ element: own.element, title, compare: made });
    else errors.push(`${where} compare ${id}: ${own.element} is not an element of the page's diagram`);
  }
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return {
    details: { matrices, byteBands: bands, formulas, compares },
    ...(options.length > 0 ? { chooser: { options } } : {}),
  };
}
