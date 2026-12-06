import { LikeC4 } from "likec4";
import type { FlowDirection } from "../extract/types.ts";
import { printDsl } from "./dsl.ts";
import type { C4Model } from "./types.ts";

const across: Partial<Record<FlowDirection, FlowDirection>> = { TB: "LR", LR: "TB" };

/**
 * The model with each view laid out in the direction that shows it larger in a frame of `aspect` (width / height):
 * the flowchart's direction, or across it (top to bottom ↔ left to right) when that fits the frame at a larger zoom.
 */
export async function orientViews(model: C4Model, aspect: number): Promise<C4Model> {
  const turned = {
    ...model,
    views: model.views.map((view) => ({ ...view, direction: across[view.direction] ?? view.direction })),
  };
  const [asDrawn, asTurned] = await Promise.all([fitScales(model, aspect), fitScales(turned, aspect)]);
  return {
    ...model,
    views: model.views.map((view, index) => {
      const better = (asTurned.get(view.id) ?? 0) > (asDrawn.get(view.id) ?? 0);
      return better ? (turned.views[index] ?? view) : view;
    }),
  };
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
