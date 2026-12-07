import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { overviewViewId } from "../c4/overview.ts";
import type { PageTexts } from "../c4/texts.ts";
import type { C4Model } from "../c4/types.ts";
import type { SpecSections } from "../extract/coverage-sections.ts";
import { documentLines, withModelFlows } from "../extract/model-flows.ts";
import { classNames, type ModelDiagram, readModels } from "../extract/models.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleFlows } from "../extract/process-flows.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { finishedErrors } from "../site/section-coverage.ts";
import { type PageFlowGroup, pageFlows } from "../site/flows.ts";
import { diagramNotes, type PageClassDiagram, pageClassDiagrams } from "../site/models.ts";
import type { SitePage } from "../site/pages.ts";
import type { PageReferences } from "../site/references.ts";
import { joinDrawings, pageJoins } from "../site/joins.ts";
import { pageTrees } from "../site/trees.ts";
import { pageScenarios, withScenarios } from "../site/scenarios.ts";
import { moduleBands } from "./page-bands.ts";
import { pageCoverageErrors } from "./page-coverage.ts";
import { moduleDrawings, withDrawings } from "./page-drawings.ts";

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
}

/**
 * The module's flows with its models and the drawings its texts name, its class diagrams, and its references. Warns of
 * the diagrams of the specification mermaid cannot read (not drawn); throws when the texts do not match.
 */
export async function modulePageParts(
  specRoot: string,
  module: ModuleSpec,
  texts: PageTexts | undefined,
  models: ReadModel[],
  spec: SpecSections,
  model: C4Model,
): Promise<ModulePageParts> {
  const added = await withModelFlows(await moduleFlows(specRoot, module), models, specRoot, module);
  if (added.errors.length > 0) throw new Error(`the models cannot be drawn:\n${added.errors.join("\n")}`);
  const { groups } = added;
  for (const [kind, unread] of [
    ["flows", groups.flatMap((group) => group.unread)],
    ["sequences", groups.flatMap((group) => group.unreadSequences)],
    ["states", groups.flatMap((group) => group.unreadStates)],
  ] as const) {
    for (const { id, reason } of unread) console.warn(`${module.slug} ${kind}: ${id} is not drawn (${reason})`);
  }
  const { flows: titles, sequences, states, classes, notes } = texts ?? {};
  const tables = moduleTables(specRoot, module);
  const flows = pageFlows(groups, titles, module.slug, sequences, tables, states);
  const documents = module.entry.dir ? documentLines(specRoot, module.entry.dir) : [];
  const own = models.filter((candidate) => candidate.module === module.slug);
  const drawings = moduleDrawings(texts, documents, module.slug, own);
  const trees = await pageTrees(own, texts?.trees, documents, module.slug);
  const byteTables = tables.flatMap((group) => group.tables);
  const bands = moduleBands(own, texts?.bands, documents, byteTables, texts?.layouts, module.slug);
  const views = model.views.filter((view) => (view.page ?? view.id) === module.slug);
  const scenarios = pageScenarios(own, texts?.scenarios, documents, spec, module.slug);
  const drawn = withDrawings(flows, { ...drawings, trees }, {});
  const sectionIds = documents.flatMap((document) => document.sections.map((section) => section.id));
  const joined = pageJoins(own, joinDrawings(drawn, trees, model, overviewViewId), sectionIds, module.slug);
  if (joined.errors.length > 0) throw new Error(`the joins do not match the page:\n${joined.errors.join("\n")}`);
  return {
    flows: withScenarios(
      withDrawings(
        flows,
        { ...drawings, trees, bands, joins: joined.joins },
        diagramNotes(notes, own, spec, module.slug),
      ),
      scenarios,
    ),
    classes: pageClassDiagrams(own, classes, module, views, spec),
    references: drawings.references,
  };
}

/** Throws, listing every mismatch, when the pages do not show the sections their texts' coverage says (see site/section-coverage.ts). */
export function assertCoverage(
  pages: SitePage[],
  texts: Record<string, PageTexts>,
  models: ModelDiagram[],
  spec: SpecSections,
): void {
  const errors = [
    ...pages.flatMap((page) => pageCoverageErrors(page, texts[page.viewId], models, spec)),
    ...finishedErrors(Object.fromEntries(Object.entries(texts).map(([page, own]) => [page, own.coverage])), spec),
  ];
  if (errors.length > 0) throw new Error(`the pages do not show the sections their texts say:\n${errors.join("\n")}`);
}
