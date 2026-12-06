import type { SpecData } from "../extract/types.ts";
import { withReturnsToEntry } from "./backward.ts";
import { colorName, moduleColors } from "./colors.ts";
import { ElementRegistry } from "./elements.ts";
import { buildModuleView } from "./module-view.ts";
import { buildOverview } from "./overview.ts";
import type { C4Model } from "./types.ts";

/** The C4 model of the specification: the overview's Container diagram and each module's Component diagram. */
export function c4Model(spec: SpecData): C4Model {
  const registry = new ElementRegistry();
  const colors: Record<string, string> = {};
  for (const module of spec.modules) {
    const hex = moduleColors[module.slug];
    if (!hex) throw new Error(`no color for the module ${module.slug} (c4/colors.ts)`);
    colors[colorName(module.slug)] = hex;
  }
  const overview = buildOverview(spec.overview, spec.modules, registry);
  const context = { modules: spec.modules, moduleFqns: overview.moduleFqns, registry };
  const moduleViews = spec.modules.map((module) => buildModuleView(module, context));
  return withReturnsToEntry({
    colors,
    elements: registry.elements,
    relations: [...overview.relations, ...moduleViews.flatMap((built) => built.relations)],
    views: [overview.view, ...moduleViews.flatMap((built) => [built.view, ...built.moreViews])],
  });
}
