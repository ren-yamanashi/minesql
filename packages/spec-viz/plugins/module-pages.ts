import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { overviewViewId } from "../c4/overview.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { C4Model } from "../c4/types.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { documentGroups } from "../extract/document-groups.ts";
import { documentLines, withModelFlows } from "../extract/model-flows.ts";
import { classNames, type ModelDiagram, readModels } from "../extract/models.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleFlows } from "../extract/process-flows.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { flowsWithBadges } from "../site/badges.ts";
import { withBreaks } from "../site/flow-breaks.ts";
import { finishedErrors } from "../site/section-coverage.ts";
import { type PageFlowGroup, pageFlows } from "../site/flows.ts";
import { diagramNotes, type PageClassDiagram, pageClassDiagrams } from "../site/models.ts";
import type { PageChooser } from "../site/compare.ts";
import type { LayoutTable } from "../site/layouts.ts";
import { pageTexts, type SitePage } from "../site/pages.ts";
import type { PageReferences } from "../site/references.ts";
import { joinDrawings, pageJoins } from "../site/joins.ts";
import { pageTrees } from "../site/trees.ts";
import { pageScenarios, withScenarios } from "../site/scenarios.ts";
import { ownTexts, supportedParts, supportShownErrors, unsupportedPageErrors } from "../site/support-coverage.ts";
import { pageDisplays } from "../site/display-coverage.ts";
import { shownText } from "../site/display-words.ts";
import type { PageClaims } from "../site/claims.ts";
import { pageSyntax } from "../site/syntax.ts";
import { moduleBands } from "./page-bands.ts";
import { type DocumentPage, moduleClaims } from "./page-claims.ts";
import { pageCoverageErrors, pageDrawings } from "./page-coverage.ts";
import { borrowedSources, detailDrawings } from "./page-details.ts";
import { moduleDrawings, withDrawings } from "./page-drawings.ts";
import { documentOf, type PageScope, scopedFlows, scopedTables, withoutParts } from "./page-scopes.ts";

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
  references: PageReferences[];
  claims: PageClaims[];
  chooser?: PageChooser;
}

/**
 * The flows of the documents the page shows (the module's page, or a child page) with the models drawn from them and
 * the drawings its texts name, its class diagrams, its references, its claims with their sources, and the elements of
 * its diagram the reader chooses (see page-details.ts; `borrow` finds a byte table of another page, `pageOf` the page
 * that shows a document). Warns of the diagrams of the specification mermaid cannot read (not drawn); throws when the
 * texts do not match.
 */
export async function modulePageParts(
  specRoot: string,
  scope: PageScope,
  texts: PageTexts | undefined,
  models: ReadModel[],
  spec: SpecSections,
  model: C4Model,
  borrow: (id: string) => LayoutTable | undefined = () => undefined,
  pageOf: (document: string) => DocumentPage | undefined = () => undefined,
): Promise<ModulePageParts> {
  const { id, module, shows, draws, children, held } = scope;
  const own = models.filter(
    (candidate) =>
      candidate.module === module.slug && shows(documentOf(candidate.from[0] ?? "")) && !held?.has(candidate.id),
  );
  const read = withBreaks(scopedFlows(await moduleFlows(specRoot, module, children), draws, held), texts?.breaks, id);
  const added = await withModelFlows(read, own, specRoot, module, children);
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
  const tables = scopedTables(moduleTables(specRoot, module), shows, held);
  const flows = flowsWithBadges(pageFlows(groups, titles, id, sequences, tables, states), texts?.badges, id);
  const documents = documentLines(specRoot, documentGroups(specRoot, module, children));
  const shown = documents.filter((document) => shows(document.document));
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
  const shownNotes = diagramNotes(notes, own, spec, id, borrowedSources(texts), texts?.notesFrom);
  const elementTitle = (fqn: string) => {
    const title = views.flatMap((view) => view.include).find((entry) => entry.fqn === fqn)?.title;
    return (title ?? model.elements.find((element) => element.fqn === fqn)?.title)?.replaceAll("\n", "");
  };
  const { details, chooser } = detailDrawings({
    texts,
    models: own,
    spec,
    documents,
    flows: withDrawings(flows, { ...drawings, trees, bands }, {}),
    notes: shownNotes,
    views,
    elementTitle,
    borrow,
    where: id,
  });
  return {
    flows: withScenarios(
      withDrawings(flows, { ...drawings, trees, bands, joins: joined.joins, syntax }, shownNotes, details),
      scenarios,
    ),
    classes: pageClassDiagrams(own, classes, module, views, spec),
    references: drawings.references,
    claims: moduleClaims(
      specRoot,
      shown.map((document) => document.document),
      texts?.coverage,
      pageOf,
      id,
    ),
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
 * site/section-coverage.ts), show a part their coverage leaves to the table of support, or use `support` where the
 * page's module has no table of support (`hasTable` tells by the page's texts; see site/support-coverage.ts). The
 * pages write the texts of the specification as pageDisplays says.
 */
export function assertCoverage(
  pages: SitePage[],
  texts: Record<string, PageTexts>,
  models: ModelDiagram[],
  spec: SpecSections,
  hasTable: (page: string) => boolean,
): void {
  const coverages = Object.fromEntries(Object.entries(texts).map(([page, own]) => [page, own.coverage]));
  const displays = pageDisplays(coverages, spec);
  const shownAs = (page: string) => (text: string) => shownText(displays(page), text);
  const drawings = Object.fromEntries(
    pages.map((page) => {
      const own = pageTexts(page);
      return [own, pageDrawings(page, models, texts[own], spec, shownAs(own))];
    }),
  );
  const errors = [
    ...pages.flatMap((page) =>
      pageCoverageErrors(page, texts[pageTexts(page)], models, spec, shownAs(pageTexts(page))),
    ),
    ...finishedErrors(coverages, spec),
    ...supportShownErrors(
      supportedParts(coverages, spec),
      drawings,
      Object.fromEntries(Object.keys(drawings).map((page) => [page, ownTexts(coverages[page], spec)])),
    ),
    ...unsupportedPageErrors(coverages, hasTable),
  ];
  if (errors.length > 0) throw new Error(`the pages do not show the sections their texts say:\n${errors.join("\n")}`);
}
