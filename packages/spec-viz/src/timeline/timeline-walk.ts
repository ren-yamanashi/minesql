import type { TimelineFlow, TimelineMessage } from "../../extract/timeline-model.ts";

/** What happens at a time of a flow: a message is sent or received (by its place in the flow's list), or a note shows. */
export type TimelineEvent =
  | { flow: number; kind: "send" | "receive"; index: number; time: number }
  | { flow: number; kind: "note"; index: number; time: number };

/** At one time of one flow: what is received first, then the notes, then what is sent. */
const order = { receive: 0, note: 1, send: 2 } as const;

/**
 * The events of every flow in the order of their times; at one time those of the flows in their order, each flow's
 * as `order` says and then in the order written.
 */
export function timelineEvents(flows: TimelineFlow[]): TimelineEvent[] {
  const events = flows.flatMap((flow, at): TimelineEvent[] => [
    ...flow.messages.flatMap((message, index): TimelineEvent[] => [
      { flow: at, kind: "send", index, time: message.at },
      { flow: at, kind: "receive", index, time: message.at + message.takes },
    ]),
    ...flow.notes.map((note, index): TimelineEvent => ({ flow: at, kind: "note", index, time: note.at })),
  ]);
  return events.sort(
    (a, b) => a.time - b.time || a.flow - b.flow || order[a.kind] - order[b.kind] || a.index - b.index,
  );
}

/** Where a playback stands: how many of the events it has shown, and the time it has reached. */
export interface TimelinePosition {
  shown: number;
  time: number;
}

/** The time of the last event shown; 0 before the first. */
export function shownTime(events: TimelineEvent[], shown: number): number {
  return shown === 0 ? 0 : (events[shown - 1]?.time ?? 0);
}

/** How many events happen by the time: those at the time included. */
export function eventsBy(events: TimelineEvent[], time: number): number {
  const index = events.findIndex((event) => event.time > time);
  return index === -1 ? events.length : index;
}

/** Where a message stands: not sent yet, on its way, or received. */
export type MessageStage = "upcoming" | "flying" | "received";

/** Where the message `index` of the flow `flow` stands once `shown` events are shown. */
export function messageStage(events: TimelineEvent[], shown: number, flow: number, index: number): MessageStage {
  const passed = events
    .slice(0, shown)
    .filter((event) => event.kind !== "note" && event.flow === flow && event.index === index);
  if (passed.some((event) => event.kind === "receive")) return "received";
  return passed.some((event) => event.kind === "send") ? "flying" : "upcoming";
}

/** How far a message on its way has gone at the time, as a share of its way from 0 to 1. */
export function flightShare(message: TimelineMessage, time: number): number {
  return Math.min(Math.max((time - message.at) / message.takes, 0), 1);
}

/** Whether the note `index` of the flow `flow` shows once `shown` events are shown. */
export function noteShown(events: TimelineEvent[], shown: number, flow: number, index: number): boolean {
  return events.slice(0, shown).some((event) => event.kind === "note" && event.flow === flow && event.index === index);
}
