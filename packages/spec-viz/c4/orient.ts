import { LikeC4 } from "likec4";
import type { FlowDirection } from "../extract/types.ts";
import { printDsl } from "./dsl.ts";
import { overviewViewId } from "./overview.ts";
import type { C4Model, C4View } from "./types.ts";

const across: Partial<Record<FlowDirection, FlowDirection>> = { TB: "LR", LR: "TB" };

/**
 * The model with each view laid out in a direction. The overview, which the reader follows from the client, and a
 * view with one entry (see entryOf) are laid out from top to bottom. Another view is laid out in the direction that
 * shows it larger in a frame of `aspect` (width / height): the flowchart's direction, or across it (top to bottom ↔
 * left to right) when that fits the frame at a larger zoom.
 */
export async function orientViews(model: C4Model, aspect: number): Promise<C4Model> {
  const downward = (view: C4View) => view.id === overviewViewId || entryOf(model, view) !== undefined;
  const turned = {
    ...model,
    views: model.views.map((view) => ({ ...view, direction: across[view.direction] ?? view.direction })),
  };
  const [asDrawn, asTurned] = await Promise.all([fitScales(model, aspect), fitScales(turned, aspect)]);
  return {
    ...model,
    views: model.views.map((view, index) => {
      if (downward(view)) return { ...view, direction: "TB" };
      const better = (asTurned.get(view.id) ?? 0) > (asDrawn.get(view.id) ?? 0);
      return better ? (turned.views[index] ?? view) : view;
    }),
  };
}

/** The only element of the view that its relations start from and none ends at; undefined when there is not one. */
export function entryOf(model: C4Model, view: C4View): string | undefined {
  const relations = model.relations.filter((relation) => relation.tag === view.tag);
  const targets = new Set(relations.map((relation) => relation.target));
  const entries = new Set(relations.map((relation) => relation.source).filter((source) => !targets.has(source)));
  return entries.size === 1 ? [...entries][0] : undefined;
}

/** For each view, the zoom at which it fits a frame of height 1 and width `aspect`. */
async function fitScales(model: C4Model, aspect: number): Promise<Map<string, number>> {
  const likec4 = await LikeC4.fromSource(printDsl(model), { printErrors: false });
  const layouted = await likec4.layoutedModel();
  return new Map(
    model.views.map((view) => {
      const { width, height } = layouted.view(view.id as never).$view.bounds;
      return [view.id, Math.min(aspect / width, 1 / height)];
    }),
  );
}
