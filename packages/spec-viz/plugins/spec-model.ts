import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite-plus";
import { withAdditions } from "../c4/additions.ts";
import { printDsl } from "../c4/dsl.ts";
import { mergedViews, withElementViews, withMergedViews } from "../c4/element-views.ts";
import { c4Model } from "../c4/generate.ts";
import { withJourneys } from "../c4/journey.ts";
import { withLifts } from "../c4/lifts.ts";
import { withModulePartners } from "../c4/module-partners.ts";
import { elementOpeners, withOpenedBy } from "../c4/opened-by.ts";
import { withFadedPartners } from "../c4/part-views.ts";
import { orientViews } from "../c4/orient.ts";
import { applyTexts, type PageTexts } from "../c4/texts.ts";
import { mainFlowIds } from "../c4/texts-yaml-views.ts";
import { acrossModules } from "../extract/across-documents.ts";
import { specSections, unshownSections } from "../extract/coverage-sections.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleTableId } from "../extract/overview.ts";
import { replacementErrors } from "../extract/sequences.ts";
import { specData } from "../extract/spec-data.ts";
import { readSupportTables } from "../extract/support-tables.ts";
import { childPages, withChildViews } from "../site/children.ts";
import { pageDisplays } from "../site/display-coverage.ts";
import { withDisplayTexts } from "../site/display-texts.ts";
import { pageLayouts } from "../site/layouts.ts";
import { withRelationNotes } from "../site/noted-drawings.ts";
import { withTablePages } from "../site/opened-tables.ts";
import { bytesPage, pageTexts, type SitePage, sitePages, withPageTexts } from "../site/pages.ts";
import { withPlacedClasses } from "../site/relation-split.ts";
import { withRelationPages } from "../site/relations.ts";
import { withStages } from "../site/stages.ts";
import { withSupport } from "../site/support.ts";
import { hiddenTexts, ownTexts, supportedDiagrams, supportedParts } from "../site/support-coverage.ts";
import { withoutHidden } from "../site/support-hiding.ts";
import { drawingTakers, emptyTablesErrors, takenDrawings, takenSources, withTakenDrawings } from "./child-drawings.ts";
import { assertCoverage, type ModulePageParts, modelsDir, modulePageParts, readModelDiagrams } from "./module-pages.ts";
import { unownedCoverage } from "./page-coverage.ts";
import { takenNotes } from "./page-details.ts";
import { withLeads } from "./page-leads.ts";
import { moduleDocumentPaths, pageScopes, scopedTables, withoutDiagrams, withoutParts } from "./page-scopes.ts";
import { relationModules, relationSlugs, withRelations } from "./relation-pages.ts";
import { sectionIndex } from "./section-index.ts";
import { takenErrors } from "./taken-errors.ts";
import { readTexts, textsDir } from "./texts-files.ts";

const here = fileURLToPath(new URL(".", import.meta.url));
export const specRoot = resolve(here, "../../../docs/specification");
/** The LikeC4 workspace: the model generated from the specification. */
export const generatedDir = resolve(here, "../.generated");
/** The tables of support of MySQL's features, one file for each directory of the specification (`<directory>.md`). */
export const supportDir = resolve(here, "../support");

const supportWords = { path: "/support", title: "MySQL 機能の対応状況" };

/** The width / height of the diagram's card on a 1440 x 900 screen (src/styles/page.css). */
const cardAspect = 1158 / 760;

const moduleId = "virtual:spec-pages";
const resolvedId = `\0${moduleId}`;

/**
 * Reads the specification and the diagrams' texts, writes the C4 model as LikeC4 DSL to the workspace, and returns the
 * site's pages with their byte tables and flowcharts, and the pages of the relations, then the pages of the documents
 * no module's directory holds, then the page of support (each module's table of support also at the end of its page).
 * Each page leaves out the parts the tables of support tell and the sequence diagrams models replace, and writes the
 * texts of the specification as site/display-coverage.ts says. Warns of the flowcharts that mermaid cannot read (not
 * drawn).
 */
export async function writeModel(): Promise<SitePage[]> {
  const spec = await specData(specRoot);
  const texts = readTexts(textsDir);
  const journeys = Object.fromEntries(
    Object.entries(texts).flatMap(([page, { journey }]) => (journey ? [[page, journey]] : [])),
  );
  const across = acrossModules(specRoot, spec.entries);
  const relations = relationModules(specRoot, spec.entries);
  const modules = [...spec.modules, ...relations, ...across];
  const paths = moduleDocumentPaths(specRoot, modules);
  const index = sectionIndex(specRoot);
  const children = childPages(modules, texts, paths, index.headings);
  // The view of a page of an element is made after the texts, from the view of the page above as its texts draw it.
  const viewless = [
    ...relations.map((relation) => relation.slug),
    ...children.filter((child) => child.view === undefined || child.element !== undefined).map((child) => child.id),
    ...across.map((module) => module.slug),
  ];
  const hasSection = (id: string) => index.headings(id.slice(0, id.indexOf("#"))).some((one) => one.id === id);
  const added = c4Model(withAdditions(spec, byPage(texts, "additions"), hasSection));
  const lifted = withLifts(withMergedViews(added, mergedViews(spec.modules, children)), byPage(texts, "lifts"));
  const merged = withFadedPartners(lifted);
  const faded = withModulePartners(withJourneys(merged, journeys), byPage(texts, "outside"));
  const texted = applyTexts(withChildViews(faded, children), texts, viewless);
  const topView = (page: string) => children.find((child) => child.id === page)?.view ?? page;
  const viewed = withElementViews(texted, children);
  const generated = withOpenedBy(viewed, byPage(texts, "openedBy"), topView, elementOpeners(viewed, children));
  const models = await readModelDiagrams(modelsDir, [...spec.modules, ...across], relationSlugs());
  const readSpec = (file: string) => (existsSync(file) ? readFileSync(file, "utf8") : undefined);
  const unshown = unshownSections(specRoot, models);
  const replacing = [
    ...unshown.errors,
    ...(await replacementErrors(models, (document) => readSpec(join(specRoot, document)))),
  ];
  if (replacing.length > 0) throw new Error(`the models cannot be drawn:\n${replacing.join("\n")}`);
  const sections = specSections(specRoot);
  const takers = drawingTakers(children, texts);
  const related = await withRelations(generated, spec, specRoot, models, children, sections, takers.takers);
  const { model, held } = related;
  const mainFlows = Object.fromEntries(
    Object.entries(texts).flatMap(([page, { mainFlow }]) => (mainFlow ? [[page, mainFlowIds(mainFlow)]] : [])),
  );
  const taken = takenDrawings(takers.takers, models, index, texts);
  const relationClasses = new Map(
    related.pages.map((page) => [
      pageTexts(page),
      (page.relation ?? page.relationShown)?.classes?.diagrams.map(({ id }) => id) ?? [],
    ]),
  );
  const ownScopes = pageScopes(modules, children, mainFlows).map((scope) =>
    relations.includes(scope.module) ? { ...scope, held, relationClasses: relationClasses.get(scope.id) ?? [] } : scope,
  );
  const scopes = withTakenDrawings(ownScopes, taken.taken);
  const unowned = [
    ...takers.errors,
    ...taken.errors,
    ...takenErrors(taken.taken, ownScopes, texts, related.classes),
    ...emptyTablesErrors(children, texts, models, index),
    ...scopes.flatMap((scope) => unownedCoverage(texts[scope.id], scope.covers, scope.id)),
  ];
  if (unowned.length > 0) throw new Error(`the texts do not match the specification:\n${unowned.join("\n")}`);
  const layouts = new Map(
    scopes.map(({ id, module, drawsTable, parts, held: drawn, children: read }) => {
      const draws = (table: string) => drawsTable(index.tableSection(table));
      const tables = scopedTables(moduleTables(specRoot, module, read), draws, drawn);
      const groups = pageLayouts(parts ? tables : withoutParts(tables), texts[id]?.layouts, id, texts[id]?.undrawn);
      return [id, groups];
    }),
  );
  const borrow = (id: string) =>
    [...layouts.values()].flatMap((groups) => groups.flatMap((group) => group.tables)).find((table) => table.id === id);
  const coverages = Object.fromEntries(Object.entries(texts).map(([page, own]) => [page, own.coverage]));
  const supported = supportedParts(coverages, sections);
  const hidden = hiddenTexts(supported);
  // The diagrams of the specification no page draws: those left to the tables of support, and those models replace.
  const replaced = models.flatMap((one) => (one.replaces === undefined ? [] : [`sequences ${one.replaces}`]));
  const leftOut = new Set([...supportedDiagrams(supported), ...replaced]);
  const displays = pageDisplays(coverages, sections);
  const bytes = new Set(children.filter(bytesPage).map((child) => child.id));
  const drawnAmong = (id: string) => (bytes.has(id) ? (layouts.get(id) ?? []) : []);
  const sources = takenSources(taken.taken, children, texts, models);
  const takenNoted = takenNotes(sources, texts, models, sections, unshown.sections);
  const parts = new Map<string, ModulePageParts>();
  for (const scope of scopes) {
    const own = await modulePageParts(
      specRoot,
      withoutDiagrams(scope, leftOut),
      texts[scope.id],
      models,
      sections,
      model,
      borrow,
      index,
      drawnAmong(scope.id),
      takenNoted,
      unshown.sections,
    );
    parts.set(scope.id, own);
  }
  mkdirSync(generatedDir, { recursive: true });
  writeFileSync(join(generatedDir, "minesql.c4"), printDsl(await orientViews(model, cardAspect)));
  const withParts = (page: SitePage): SitePage => {
    const groups = page.bytes ? [] : (layouts.get(pageTexts(page)) ?? []);
    const { flows = [], classes = [], moreNotes, chooser } = parts.get(pageTexts(page)) ?? {};
    if (page.relation && texts[pageTexts(page)]?.purpose !== undefined) {
      throw new Error(`${pageTexts(page)} purpose: the purpose of a relation's page is in texts/relations/`);
    }
    const placed = new Set(flows.flatMap((group) => (group.classes ?? []).map(({ id }) => id)));
    const shown = withRelationNotes({
      ...withPageTexts(page, texts[pageTexts(page)], flows, moreNotes),
      ...(page.relation ? { relation: withPlacedClasses(page.relation, placed) } : {}),
      ...(page.relationShown ? { relationShown: withPlacedClasses(page.relationShown, placed) } : {}),
      // The overview's elements are the rows of the module table: a module's name, its role and its page.
      ...(page.path === "/" ? { drawnTables: [moduleTableId] } : {}),
      ...(groups.length > 0 ? { layouts: groups } : {}),
      ...(classes.length > 0 ? { classes } : {}),
      ...(chooser ? { chooser } : {}),
    });
    const own = ownTexts(coverages[pageTexts(page)], sections);
    const kept = withoutHidden(shown, new Set([...hidden].filter((text) => !own.has(text))));
    return withDisplayTexts(kept, displays(pageTexts(page)));
  };
  const modulePages = sitePages(spec, children, across).map(withParts);
  const relationPages = related.pages.map(withParts);
  const hasTable = (page: string) => {
    const dir = modules.find((module) => module.slug === page.split("/")[0])?.entry.dir;
    return dir !== undefined && existsSync(join(supportDir, `${dir}.md`));
  };
  assertCoverage([...modulePages, ...relationPages], texts, models, sections, hasTable, sources);
  const first = modulePages.findIndex((page) => page.across);
  const acrossPages = first === -1 ? [] : modulePages.slice(first);
  const inModules = first === -1 ? modulePages : modulePages.slice(0, first);
  const all = withTablePages([...withRelationPages(inModules, relationPages, spec.entries), ...acrossPages]);
  const pages = withStages(all, children);
  return withLeads(withSupport(pages, modules, readSupportTables(supportDir, specRoot), supportWords), texts);
}

/** The value of the key of each page's texts that has it, keyed by the page. */
function byPage<K extends keyof PageTexts>(texts: Record<string, PageTexts>, key: K) {
  return Object.fromEntries(
    Object.entries(texts).flatMap(([page, own]) => (own[key] === undefined ? [] : [[page, own[key]]])),
  ) as Record<string, NonNullable<PageTexts[K]>>;
}

/**
 * `import pages from "virtual:spec-pages"`: the site's pages. The dev server restarts when the specification or the
 * texts change, and the build writes the entry HTML to each page's path so that a static host serves every path.
 */
export function specModelPlugin(pages: SitePage[]): Plugin {
  return {
    name: "minesql:spec-model",
    resolveId: (id) => (id === moduleId ? resolvedId : undefined),
    load: (id) => (id === resolvedId ? `export default ${JSON.stringify(pages)};` : undefined),
    configureServer(server) {
      server.watcher.add([specRoot, textsDir, modelsDir, supportDir]);
      server.watcher.on("change", (file) => {
        const markdown = [specRoot, modelsDir, supportDir].some((dir) => file.startsWith(dir)) && file.endsWith(".md");
        const source = markdown || file.startsWith(textsDir);
        // Vite restarts the server when the code the config imports changes (this plugin and the code it reads), but
        // keeps the server with the code as it was when that restart fails (the texts do not match the specification
        // yet). Restarting here too, instead of writing the model with this server's code, reads the code as it is now.
        if (source) void server.restart();
      });
    },
    writeBundle(options, bundle) {
      const entry = bundle["index.html"];
      if (entry?.type !== "asset" || !options.dir) return;
      for (const page of pages) {
        if (page.path === "/") continue;
        mkdirSync(join(options.dir, page.path), { recursive: true });
        writeFileSync(join(options.dir, page.path, "index.html"), entry.source);
      }
    },
  };
}
