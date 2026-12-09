import { flowEnd, type TimelineModel } from "../../extract/timeline-model.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import type { TextGroup, TextItem } from "../ui/diagram-text.ts";
import { type TimelineEvent, timelineEvents } from "./timeline-walk.ts";

/** What happens at the event, in the words of the drawing, for the announcement of the step. */
export function eventText(timeline: TimelineModel, event: TimelineEvent, words: UiTexts["timeline"]): string {
  const flow = timeline.flows[event.flow];
  if (!flow) return "";
  if (event.kind === "note") return fill(words.noted, { flow: flow.title, text: flow.notes[event.index]?.text ?? "" });
  const message = flow.messages[event.index];
  if (!message) return "";
  const values = { flow: flow.title, from: message.from, to: message.to, text: message.text };
  return fill(event.kind === "send" ? words.sent : words.received, values);
}

/**
 * The drawing as text: each flow under its title, with its messages (the times each is sent and received) and its
 * notes in the order of time, then the time it ends at.
 */
export function timelineText(timeline: TimelineModel, words: UiTexts["timeline"]): TextGroup[] {
  const events = timelineEvents(timeline.flows);
  return timeline.flows.map((flow, at) => {
    const item = (event: TimelineEvent): TextItem[] => {
      if (event.flow !== at || event.kind === "receive") return [];
      if (event.kind === "note") {
        const text = fill(words.note, { at: event.time, text: flow.notes[event.index]?.text ?? "" });
        return [{ key: `note ${event.index}`, text, children: [] }];
      }
      const message = flow.messages[event.index];
      if (!message) return [];
      const { from, to, text } = message;
      const values = { from, to, text, at: message.at, received: message.at + message.takes };
      return [{ key: `message ${event.index}`, text: fill(words.message, values), children: [] }];
    };
    return {
      heading: fill(words.flow, { title: flow.title }),
      items: [...events.flatMap(item), { key: "end", text: fill(words.ends, { at: flowEnd(flow) }), children: [] }],
    };
  });
}
