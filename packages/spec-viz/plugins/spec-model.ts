import { mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite-plus";
import { printDsl } from "../c4/dsl.ts";
import { c4Model } from "../c4/generate.ts";
import { withJourneys } from "../c4/journey.ts";
import { orientViews } from "../c4/orient.ts";
import { applyTexts } from "../c4/texts.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleFlows } from "../extract/process-flows.ts";
import { specData } from "../extract/spec-data.ts";
import { type PageFlowGroup, pageFlows } from "../site/flows.ts";
import { pageLayouts } from "../site/layouts.ts";
import { type SitePage, sitePages, withPageTexts } from "../site/pages.ts";
import { withRelationPages } from "../site/relations.ts";
import { withRelations } from "./relation-pages.ts";
import { readTexts, textsDir } from "./texts-files.ts";

const here = fileURLToPath(new URL(".", import.meta.url));
export const specRoot = resolve(here, "../../../docs/specification");
/** The LikeC4 workspace: the model generated from the specification. */
export const generatedDir = resolve(here, "../.generated");

/** The width / height of the diagram's card on a 1440 x 900 screen (src/styles/page.css). */
const cardAspect = 1158 / 760;

const moduleId = "virtual:spec-pages";
const resolvedId = `\0${moduleId}`;

/**
 * Reads the specification and the diagrams' texts, writes the C4 model as LikeC4 DSL to the workspace, and returns the
 * site's pages with their byte tables and flowcharts, and the pages of the relations. Warns of the flowcharts that mermaid cannot read (not drawn).
 */
export async function writeModel(): Promise<SitePage[]> {
  const spec = await specData(specRoot);
  const texts = readTexts(textsDir);
  const journeys = Object.fromEntries(
    Object.entries(texts).flatMap(([page, { journey }]) => (journey ? [[page, journey]] : [])),
  );
  const generated = applyTexts(withJourneys(c4Model(spec), journeys), texts);
  const { model, pages: relationPages } = await withRelations(generated, spec, specRoot);
  const layouts = new Map(
    spec.modules.map((module) => [
      module.slug,
      pageLayouts(
        moduleTables(specRoot, module),
        texts[module.slug]?.layouts,
        module.slug,
        texts[module.slug]?.undrawn,
      ),
    ]),
  );
  const flows = new Map<string, PageFlowGroup[]>();
  for (const module of spec.modules) {
    const groups = await moduleFlows(specRoot, module);
    for (const unread of groups.flatMap((group) => group.unread)) {
      console.warn(`${module.slug} flows: ${unread.id} is not drawn (${unread.reason})`);
    }
    for (const unread of groups.flatMap((group) => group.unreadSequences)) {
      console.warn(`${module.slug} sequences: ${unread.id} is not drawn (${unread.reason})`);
    }
    for (const unread of groups.flatMap((group) => group.unreadStates)) {
      console.warn(`${module.slug} states: ${unread.id} is not drawn (${unread.reason})`);
    }
    const { flows: titles, sequences, states } = texts[module.slug] ?? {};
    const tables = moduleTables(specRoot, module);
    flows.set(module.slug, pageFlows(groups, titles, module.slug, sequences, tables, states));
  }
  mkdirSync(generatedDir, { recursive: true });
  writeFileSync(join(generatedDir, "minesql.c4"), printDsl(await orientViews(model, cardAspect)));
  const modulePages = sitePages(spec).map((page) => {
    const groups = layouts.get(page.viewId) ?? [];
    return {
      ...withPageTexts(page, texts[page.viewId], flows.get(page.viewId) ?? []),
      ...(groups.length > 0 ? { layouts: groups } : {}),
    };
  });
  return withRelationPages(modulePages, relationPages, spec.entries);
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
      server.watcher.add([specRoot, textsDir]);
      server.watcher.on("change", (file) => {
        const source = (file.startsWith(specRoot) && file.endsWith(".md")) || file.startsWith(textsDir);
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
