import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite-plus";
import { specData } from "../extract/spec-data.ts";

const moduleId = "virtual:spec-data";
const resolvedId = `\0${moduleId}`;
const specRoot = resolve(fileURLToPath(new URL(".", import.meta.url)), "../../../docs/specification");

/** `import data from "virtual:spec-data"`: the diagram data, read from docs/specification when Vite builds or serves. */
export function specDataPlugin(): Plugin {
  return {
    name: "minesql:spec-data",
    resolveId: (id) => (id === moduleId ? resolvedId : undefined),
    load(id) {
      if (id !== resolvedId) return undefined;
      return `export default ${JSON.stringify(specData(specRoot))};`;
    },
    configureServer(server) {
      server.watcher.add(specRoot);
      server.watcher.on("change", (file) => {
        if (!file.startsWith(specRoot) || !file.endsWith(".md")) return;
        const loaded = server.moduleGraph.getModuleById(resolvedId);
        if (loaded) server.moduleGraph.invalidateModule(loaded);
        server.ws.send({ type: "full-reload" });
      });
    },
  };
}
