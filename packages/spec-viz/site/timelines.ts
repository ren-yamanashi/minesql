import type { ModelDiagram } from "../extract/models.ts";
import { parseTimelineModel, type TimelineModel } from "../extract/timeline-model.ts";

/** A model of flows on one axis of time of models/ as the page draws it. */
export interface PageTimeline extends TimelineModel {
  /** The model's file (`protocol/request.md`). */
  id: string;
  /** Empty when the page shows no title above the drawing. */
  title: string;
  /** Orders the page's diagrams and tables as the documents write them. */
  at: number;
  /** The sections it is drawn from, the first the one it stands under. */
  from: string[];
}

/** A section of the page a model may be drawn from: its id, and where its heading is on the page. */
export interface TimelineSection {
  id: string;
  at: number;
}

/**
 * The models of flows on one axis of time among `models`, each with its title of `titles` (keyed by the model's file),
 * placed at the heading of the first section it is drawn from. Lists every mismatch: a model without a title or a title
 * of no such model, a section that is not one of `sections`, and a model that cannot be read.
 */
export function pageTimelines(
  models: ModelDiagram[],
  titles: Record<string, string> | undefined,
  sections: TimelineSection[],
  where: string,
): { timelines: PageTimeline[]; errors: string[] } {
  const own = models.filter((model) => model.kind === "timeline");
  const errors = Object.keys(titles ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where} timelines: ${id} is not a model of a timeline`);
  const timelines = own.flatMap((model) => {
    const title = titles?.[model.id];
    const from = model.from.map((id) => sections.find((section) => section.id === id));
    const failed = [
      ...(title === undefined ? [`${where} timelines: no title for ${model.id}`] : []),
      ...model.from
        .filter((_, index) => from[index] === undefined)
        .map((id) => `${where} timelines ${model.id}: ${id} is not a section of the page`),
    ];
    let read: TimelineModel | undefined;
    try {
      read = parseTimelineModel(model.source, `models/${model.id}`);
    } catch (error) {
      failed.push(error instanceof Error ? error.message : String(error));
    }
    errors.push(...failed);
    if (failed.length > 0 || !read || title === undefined) return [];
    return [{ id: model.id, title, at: from[0]?.at ?? 0, from: model.from, ...read }];
  });
  return { timelines, errors };
}
