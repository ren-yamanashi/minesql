import { copyFileSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { LikeC4 } from "likec4";
import type { LayoutedView } from "likec4/core/types";
import type { Plugin } from "vite-plus";
import { driftLines } from "../c4/drifts.ts";

const here = fileURLToPath(new URL(".", import.meta.url));
/** The views' manual layouts (`<view id>.likec4.snap`), made from draw.io by `vp run layout:import <file.drawio>`. */
export const layoutsDir = resolve(here, "../layouts");
export const layoutSuffix = ".likec4.snap";

/** Puts the manual layouts where LikeC4 reads them in the workspace (its default `.likec4`), replacing those there. */
export function placeManualLayouts(workspace: string): void {
  const placed = placedDir(workspace);
  rmSync(placed, { recursive: true, force: true });
  mkdirSync(placed, { recursive: true });
  for (const file of layoutFiles(layoutsDir)) copyFileSync(join(layoutsDir, file), join(placed, file));
}

/**
 * Throws, listing what differs, when a manual layout placed in the workspace does not match the view the workspace's
 * model draws (LikeC4 would draw the layout as it is, without the elements and relations added since), or is the
 * layout of no view.
 */
export async function assertLayoutsMatch(workspace: string): Promise<void> {
  const likec4 = await LikeC4.fromWorkspace(workspace, { logger: false });
  try {
    const model = await likec4.layoutedModel();
    const views = [...model.views()];
    const layouts = placedLayouts(workspace);
    const errors = [
      ...layoutFiles(placedDir(workspace))
        .filter((file) => !views.some((view) => `${view.id}${layoutSuffix}` === file))
        .map((file) => `layouts/${file}: no view has this id`),
      ...views
        .filter((view) => view.hasManualLayout)
        .flatMap((view) => {
          const lines = [
            ...driftLines(view.$layouted, view.$view),
            ...layouts
              .filter((layout) => layout.id === view.id)
              .flatMap((layout) => reorderedLines(layout, view.$view)),
          ];
          return lines.length > 0 ? [`layouts/${view.id}${layoutSuffix}:`, ...lines.map((line) => `  ${line}`)] : [];
        }),
    ];
    if (errors.length > 0) {
      throw new Error(
        `the manual layouts do not match the model: draw the change in draw.io and run \`vp run layout:import <file.drawio>\`\n${errors.join("\n")}`,
      );
    }
  } finally {
    likec4.dispose();
  }
}

/** Restarts the dev server when a manual layout changes: the layouts are placed and checked as the server starts. */
export function manualLayoutsPlugin(): Plugin {
  return {
    name: "minesql:manual-layouts",
    configureServer(server) {
      server.watcher.add(layoutsDir);
      server.watcher.on("all", (_event, file) => {
        if (file.startsWith(layoutsDir)) void server.restart();
      });
    },
  };
}

function placedDir(workspace: string): string {
  return join(workspace, ".likec4");
}

function placedLayouts(workspace: string): LayoutedView[] {
  const dir = placedDir(workspace);
  return layoutFiles(dir).map((file) => JSON.parse(readFileSync(join(dir, file), "utf8")) as LayoutedView);
}

/**
 * The pairs of elements with two or more relations between them whose labels come in another order in the layout than
 * in the model. LikeC4 matches the lines of such a pair to its relations in their order, and reports no drift when
 * their labels differ.
 */
function reorderedLines(layout: LayoutedView, model: LayoutedView): string[] {
  const inLayout = labelsByEnds(layout);
  return [...labelsByEnds(model)].flatMap(([ends, labels]) => {
    const laidOut = inLayout.get(ends) ?? [];
    if (Math.max(labels.length, laidOut.length) < 2 || quoted(labels) === quoted(laidOut)) return [];
    return [`order-changed: relations ${ends}: the layout has ${quoted(laidOut)}, the model has ${quoted(labels)}`];
  });
}

function labelsByEnds(view: LayoutedView): Map<string, string[]> {
  const labels = new Map<string, string[]>();
  for (const edge of view.edges) {
    const ends = `${edge.source} -> ${edge.target}`;
    labels.set(ends, [...(labels.get(ends) ?? []), edge.label ?? ""]);
  }
  return labels;
}

function quoted(labels: string[]): string {
  return labels.map((label) => `'${label}'`).join(", ");
}

function layoutFiles(dir: string): string[] {
  return existsSync(dir) ? readdirSync(dir).filter((file) => file.endsWith(layoutSuffix)) : [];
}
