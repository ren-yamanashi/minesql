import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { overviewViewId } from "../c4/overview.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { C4Model } from "../c4/types.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { documentGroups } from "../extract/document-groups.ts";
import { flowOwner } from "../extract/flow-owners.ts";
import { documentLines, modelStateLists, withModelFlows } from "../extract/model-flows.ts";
import { classNames, type ModelDiagram, readModels } from "../extract/models.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleFlows } from "../extract/process-flows.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { flowsWithBadges } from "../site/badges.ts";
import { withBreaks } from "../site/flow-breaks.ts";
import { withFlowOutside } from "../site/flow-outside.ts";
import { withParticipants } from "../site/participants.ts";
import { finishedErrors } from "../site/section-coverage.ts";
import { type PageFlowGroup, type PageNote, pageFlows } from "../site/flows.ts";
import { diagramNotes, type PageClassDiagram, pageClassDiagrams, withClassNotes } from "../site/models.ts";
import type { PageChooser } from "../site/compare.ts";
import { type LayoutGroup, layoutBands, type LayoutTable } from "../site/layouts.ts";
import { moreDiagramSections, pageTexts, type SitePage } from "../site/pages.ts";
import { joinDrawings, pageJoins } from "../site/joins.ts";
import { pageTrees } from "../site/trees.ts";
import { pageScenarios, withScenarios } from "../site/scenarios.ts";
import { ownTexts, supportedParts, supportShownErrors, unsupportedPageErrors } from "../site/support-coverage.ts";
import { cutErrors, pageDisplays } from "../site/display-coverage.ts";
import { shownText } from "../site/display-words.ts";
import { pageSyntax } from "../site/syntax.ts";
import { siteDrawings } from "../site/section-coverage.ts";
import { withOrder } from "./drawing-order.ts";
import { moduleBands } from "./page-bands.ts";
import { pageCoverageErrors, pageDrawings } from "./page-coverage.ts";
import { borrowedSources, detailDrawings } from "./page-details.ts";
import { moduleDrawings, withDrawings } from "./page-drawings.ts";
import { documentOf, type PageScope, scopedFlows, scopedTables, withoutParts } from "./page-scopes.ts";
import { modelPlace, type SectionIndex, sectionIndex } from "./section-index.ts";

/** The diagrams the site writes: `models/<module>/<file>.md`. */
export const modelsDir = resolve(fileURLToPath(new URL(".", import.meta.url)), "../models");

/** A model of models/ with the names of its classes, when it is a class diagram. */
export type ReadModel = ModelDiagram & { classes: string[] };

/**
 * The models of models/ (see extract/models.ts). Throws when a model is of neither a module nor a relation whose page
 * is `/<slug>` (`relations`), or mermaid cannot read it.
 */
export async function readModelDiagrams(
  dir: string,
  modules: ModuleSpec[],
  relations: string[] = [],
): Promise<ReadModel[]> {
  const models = readModels(dir);
  const errors = models
    .filter((model) => !modules.some((module) => module.slug === model.module) && !relations.includes(model.module))
    .map((model) => `models/${model.id}: ${model.module} is not the page of a module or a relation`);
  const read = await Promise.all(
    models.map(async (model) => {
      if (model.kind !== "classDiagram") return { ...model, classes: [] };
      try {
        return { ...model, classes: await classNames(model.source) };
      } catch (error) {
        errors.push(`models/${model.id}: ${error instanceof Error ? error.message : String(error)}`);
        return { ...model, classes: [] };
      }
    }),
  );
  if (errors.length > 0) throw new Error(`the models cannot be drawn:\n${errors.join("\n")}`);
  return read;
}

/** What a module's page draws besides its diagrams of the parts and its byte tables. */
export interface ModulePageParts {
  flows: PageFlowGroup[];
  classes: PageClassDiagram[];
  /** The notes below the module's further diagrams, keyed by their views (see moreDiagramSections). */
  moreNotes: Record<string, PageNote[]>;
  chooser?: PageChooser;
}

/**
 * The flows of the documents the page shows (the module's page, or a child page) with the models drawn from them, the
 * drawings its texts name and the byte tables it draws among them (`layouts`, see layoutBands), in the order its texts
 * say (see drawing-order.ts), its class diagrams, and the elements of its diagram the reader chooses (see
 * page-details.ts; `borrow` finds a byte table of another page, `taken` gives the notes below the drawings other pages
 * take, see takenNotes; `unshown` has the sections of the models' `unshownFrom`, see diagramNotes). Warns of the
 * diagrams of the specification mermaid cannot read (not drawn); throws when the texts do not match.
 */
export async function modulePageParts(
  specRoot: string,
  scope: PageScope,
  texts: PageTexts | undefined,
  models: ReadModel[],
  spec: SpecSections,
  model: C4Model,
  borrow: (id: string) => LayoutTable | undefined = () => undefined,
  index: SectionIndex = sectionIndex(specRoot),
  layouts: LayoutGroup[] = [],
  taken: Record<string, string[]> = {},
  unshown: SpecSections = new Map(),
): Promise<ModulePageParts> {
  const { id, module, shows, draws, children, held } = scope;
  const own = models.filter((candidate) => scope.drawsModel(modelPlace(candidate, index)) && !held?.has(candidate.id));
  const owner = flowOwner(specRoot, module, id);
  const broken = withBreaks(scopedFlows(await moduleFlows(specRoot, module, children), draws, held), texts?.breaks, id);
  const read = withParticipants(await withFlowOutside(broken, texts?.flowOutside, id, owner), texts?.participants, id);
  const added = await withModelFlows(read, own, specRoot, module, children, owner);
  if (added.errors.length > 0) throw new Error(`the models cannot be drawn:\n${added.errors.join("\n")}`);
  const groups = scope.parts ? added.groups : withoutParts(added.groups);
  for (const [kind, unread] of [
    ["flows", groups.flatMap((group) => group.unread)],
    ["sequences", groups.flatMap((group) => group.unreadSequences)],
    ["states", groups.flatMap((group) => group.unreadStates)],
  ] as const) {
    for (const { id: drawing, reason } of unread) console.warn(`${id} ${kind}: ${drawing} is not drawn (${reason})`);
  }
  const { flows: titles, sequences, states, classes, notes } = texts ?? {};
  const all = moduleTables(specRoot, module, children);
  const tables = scopedTables(all, (table) => scope.drawsTable(index.tableSection(table)), held);
  // A message opens a table a page of byte tables below draws in the page's place as it would on the page.
  const opened = scopedTables(all, (table) => scope.movesTable(index.tableSection(table)), held);
  const documents = documentLines(specRoot, documentGroups(specRoot, module, children));
  const lists = await modelStateLists(
    models.filter((candidate) => candidate.module === module.slug || own.includes(candidate)),
    documents,
  );
  const drawnFlows = pageFlows(groups, titles, id, sequences, [...tables, ...opened], states, lists, texts?.opens);
  const flows = flowsWithBadges(drawnFlows, texts?.badges, id);
  const shown = documents
    .filter((document) => shows(document.document))
    .map((document) => ({ ...document, sections: document.sections.filter((section) => scope.drawsFrom(section.id)) }));
  const drawings = moduleDrawings(texts, shown, id, own);
  const trees = await pageTrees(own, texts?.trees, shown, id);
  const byteTables = tables.flatMap((group) => group.tables);
  const bands = moduleBands(own, bandTitles(texts, own), shown, byteTables, texts?.layouts, id);
  const views = model.views.filter((view) => (view.page ?? view.id) === id);
  const scenarios = pageScenarios(own, texts?.scenarios, shown, spec, id);
  const syntax = pageSyntax(own, texts?.syntax, shown, id);
  const drawn = withDrawings(flows, { ...drawings, trees }, {});
  const sectionIds = shown.flatMap((document) => document.sections.map((section) => section.id));
  const joined = pageJoins(own, joinDrawings(drawn, trees, model, overviewViewId), sectionIds, id);
  if (joined.errors.length > 0) throw new Error(`the joins do not match the page:\n${joined.errors.join("\n")}`);
  const more = moreDiagramSections(module);
  const sources = { ...borrowedSources(texts), ...more };
  const allNotes = diagramNotes(notes, own, spec, id, sources, texts?.notesFrom, unshown);
  const moreNotes = Object.fromEntries(Object.entries(allNotes).filter(([key]) => key in more));
  const shownNotes = Object.fromEntries(Object.entries(allNotes).filter(([key]) => !(key in more)));
  const elementTitle = (fqn: string) => {
    const title = views.flatMap((view) => view.include).find((entry) => entry.fqn === fqn)?.title;
    return (title ?? model.elements.find((element) => element.fqn === fqn)?.title)?.replaceAll("\n", "");
  };
  const offset = (document: string) => documents.find((one) => one.document === document)?.offset ?? 0;
  const placed = layoutBands(layouts, (table) => offset(documentOf(table)) + index.tableLine(table));
  const { details, chooser } = detailDrawings({
    texts,
    models: own,
    spec,
    documents,
    drawsFrom: (section) => sectionIds.includes(section),
    // A cell of a section laid side by side may hold a byte table of the page drawn as a band too.
    flows: withDrawings(flows, { ...drawings, trees, bands }, {}, { byteBands: placed }),
    notes: allNotes,
    taken,
    views,
    elementTitle,
    borrow,
    where: id,
  });
  const elements = new Set(model.elements.map((one) => one.fqn));
  const noted = withClassNotes(pageClassDiagrams(own, classes, module, views, spec, id, elements), shownNotes);
  const banded = placed.length > 0 ? { ...details, byteBands: [...(details.byteBands ?? []), ...placed] } : details;
  const named = { ...drawings, trees, bands, joins: joined.joins, syntax };
  const above = [...noted.classes.map((one) => one.id), ...(scope.relationClasses ?? [])];
  const ordered = { models: own, classes: above, drawsFrom: scope.drawsFrom, chooser };
  return {
    flows: withOrder(
      withScenarios(withDrawings(flows, named, noted.notes, banded), scenarios),
      texts,
      ordered,
      index,
      id,
    ),
    classes: noted.classes,
    moreNotes,
    ...(chooser ? { chooser } : {}),
  };
}

/** The titles of `bands` of the band diagrams: those not for a table of models/ nor placing a byte table of a page. */
function bandTitles(texts: PageTexts | undefined, models: ModelDiagram[]): Record<string, string> {
  const tables = new Set(models.filter((model) => model.kind === "table").map((model) => model.id));
  return Object.fromEntries(
    Object.entries(texts?.bands ?? {}).flatMap(([id, band]) =>
      typeof band === "string" && !tables.has(id) ? [[id, band]] : [],
    ),
  );
}

/**
 * Throws, listing every mismatch, when the pages do not show the sections their texts' coverage says (see
 * site/section-coverage.ts; a drawing or a model coverage names may be any page's), show a part their coverage leaves
 * to the table of support, or use `support` where the page's module has no table of support (`hasTable` tells by the
 * page's texts; see site/support-coverage.ts), and when two sections trim or reword one text in two ways (see
 * cutErrors). The pages write the texts of the specification as pageDisplays says. `taken` gives, by the page, the
 * sections the drawings it takes are drawn from (see takenSources).
 */
export function assertCoverage(
  pages: SitePage[],
  texts: Record<string, PageTexts>,
  models: ModelDiagram[],
  spec: SpecSections,
  hasTable: (page: string) => boolean,
  taken: Map<string, Record<string, string[]>> = new Map(),
): void {
  const coverages = Object.fromEntries(Object.entries(texts).map(([page, own]) => [page, own.coverage]));
  const displays = pageDisplays(coverages, spec);
  const shownAs = (page: string) => (text: string) => shownText(displays(page), text);
  const drawings = Object.fromEntries(
    pages.map((page) => {
      const own = pageTexts(page);
      return [own, pageDrawings(page, models, texts[own], spec, shownAs(own), taken.get(own))];
    }),
  );
  const site = siteDrawings(Object.values(drawings), models);
  // A document one page's coverage finishes is finished on each page that shows sections of it.
  const finished = [...new Set(Object.values(coverages).flatMap((coverage) => coverage?.finished ?? []))];
  const finishing = (own: PageTexts | undefined) =>
    own?.coverage ? { ...own, coverage: { ...own.coverage, finished } } : own;
  const errors = [
    ...pages.flatMap((page) =>
      pageCoverageErrors(page, finishing(texts[pageTexts(page)]), models, spec, shownAs(pageTexts(page)), site),
    ),
    ...finishedErrors(coverages, spec),
    ...cutErrors(coverages, spec),
    ...supportShownErrors(
      supportedParts(coverages, spec),
      drawings,
      Object.fromEntries(Object.keys(drawings).map((page) => [page, ownTexts(coverages[page], spec)])),
    ),
    ...unsupportedPageErrors(coverages, hasTable),
  ];
  if (errors.length > 0) throw new Error(`the pages do not show the sections their texts say:\n${errors.join("\n")}`);
}
