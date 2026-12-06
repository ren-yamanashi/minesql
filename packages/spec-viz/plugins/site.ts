import { oxContentReact } from "@ox-content/vite-plugin-react";
import react from "@vitejs/plugin-react";
import { LikeC4VitePlugin } from "likec4/vite-plugin";
import type { PluginOption } from "vite-plus";
import { assertLayoutsMatch, manualLayoutsPlugin, placeManualLayouts } from "./manual-layouts.ts";
import { generatedDir, specModelPlugin, writeModel } from "./spec-model.ts";
import { uiTextsPlugin } from "./ui-texts.ts";

/** The site's plugins. The model is written before the LikeC4 plugin starts, since it loads the workspace at start. */
export async function sitePlugins(): Promise<PluginOption[]> {
  const pages = await writeModel();
  placeManualLayouts(generatedDir);
  await assertLayoutsMatch(generatedDir);
  return [
    specModelPlugin(pages),
    uiTextsPlugin(),
    manualLayoutsPlugin(),
    react(),
    oxContentReact({ srcDir: "pages", embeds: false }),
    LikeC4VitePlugin({ workspace: generatedDir, throwIfInvalid: true }),
  ];
}
