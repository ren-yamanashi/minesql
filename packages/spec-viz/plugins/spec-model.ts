import { mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite-plus";
import { printDsl } from "../c4/dsl.ts";
import { c4Model } from "../c4/generate.ts";
import { orientViews } from "../c4/orient.ts";
import { applyTexts } from "../c4/texts.ts";
import { specData } from "../extract/spec-data.ts";
import { type SitePage, sitePages } from "../site/pages.ts";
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
 * site's pages.
 */
export async function writeModel(): Promise<SitePage[]> {
  const spec = await specData(specRoot);
  const model = applyTexts(c4Model(spec), readTexts(textsDir));
  mkdirSync(generatedDir, { recursive: true });
  writeFileSync(join(generatedDir, "minesql.c4"), printDsl(await orientViews(model, cardAspect)));
  return sitePages(spec);
}

/**
 * `import pages from "virtual:spec-pages"`: the site's pages. The dev server regenerates the model when the
 * specification or the texts change (the LikeC4 plugin reloads the views from the workspace), and the build writes the entry
 * HTML to each page's path so that a static host serves every path.
 */
export function specModelPlugin(initial: SitePage[]): Plugin {
  let pages = initial;
  return {
    name: "minesql:spec-model",
    resolveId: (id) => (id === moduleId ? resolvedId : undefined),
    load: (id) => (id === resolvedId ? `export default ${JSON.stringify(pages)};` : undefined),
    configureServer(server) {
      server.watcher.add([specRoot, textsDir]);
      server.watcher.on("change", (file) => {
        const source = (file.startsWith(specRoot) && file.endsWith(".md")) || file.startsWith(textsDir);
        if (!source) return;
        void writeModel().then(
          (next) => {
            pages = next;
            const loaded = server.moduleGraph.getModuleById(resolvedId);
            if (loaded) server.moduleGraph.invalidateModule(loaded);
            server.ws.send({ type: "full-reload" });
          },
          (error: unknown) => server.config.logger.error(String(error)),
        );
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
