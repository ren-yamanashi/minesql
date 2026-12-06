import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { Plugin } from "vite-plus";
import { parseUiTexts } from "../site/ui-texts.ts";
import { textsDir } from "./texts-files.ts";

const moduleId = "virtual:ui-texts";
const resolvedId = `\0${moduleId}`;

/** `import texts from "virtual:ui-texts"`: the words of the parts every page shares (`texts/ui/controls.yaml`). */
export function uiTextsPlugin(): Plugin {
  const file = join(textsDir, "ui", "controls.yaml");
  const texts = parseUiTexts(readFileSync(file, "utf8"), "ui/controls.yaml");
  return {
    name: "minesql:ui-texts",
    resolveId: (id) => (id === moduleId ? resolvedId : undefined),
    load: (id) => (id === resolvedId ? `export default ${JSON.stringify(texts)};` : undefined),
  };
}
