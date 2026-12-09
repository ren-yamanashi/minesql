import { describe, expect, it } from "vite-plus/test";
import type { TimelineFlow } from "../../extract/timeline-model.ts";
import {
  eventsBy,
  flightShare,
  messageStage,
  noteShown,
  shownTime,
  type TimelineEvent,
  timelineEvents,
} from "./timeline-walk.ts";

const waits: TimelineFlow = {
  title: "待つ",
  messages: [
    { from: "C", to: "S", text: "要求 2", at: 2, takes: 1 },
    { from: "C", to: "S", text: "要求 1", at: 0, takes: 1 },
    { from: "S", to: "C", text: "応答 1", at: 1, takes: 1 },
  ],
  notes: [{ at: 2, text: "受け取ってから送る" }],
};
const pipelines: TimelineFlow = {
  title: "待たない",
  messages: [
    { from: "C", to: "S", text: "要求 1", at: 0, takes: 1 },
    { from: "C", to: "S", text: "要求 2", at: 0.5, takes: 1 },
  ],
  notes: [],
};

describe("timelineEvents", () => {
  it("orders the events of every flow by time; at one time by flow, then what is received, the notes and what is sent", () => {
    // WHEN
    const result = timelineEvents([waits, pipelines]);

    // THEN
    expect(result).toEqual([
      { flow: 0, kind: "send", index: 1, time: 0 },
      { flow: 1, kind: "send", index: 0, time: 0 },
      { flow: 1, kind: "send", index: 1, time: 0.5 },
      { flow: 0, kind: "receive", index: 1, time: 1 },
      { flow: 0, kind: "send", index: 2, time: 1 },
      { flow: 1, kind: "receive", index: 0, time: 1 },
      { flow: 1, kind: "receive", index: 1, time: 1.5 },
      { flow: 0, kind: "receive", index: 2, time: 2 },
      { flow: 0, kind: "note", index: 0, time: 2 },
      { flow: 0, kind: "send", index: 0, time: 2 },
      { flow: 0, kind: "receive", index: 0, time: 3 },
    ]);
  });
});

describe("shownTime and eventsBy", () => {
  const events = timelineEvents([waits, pipelines]);

  it("gives the time of the last event shown, 0 before the first", () => {
    // WHEN
    const result = [0, 1, 3, 11].map((shown) => shownTime(events, shown));

    // THEN
    expect(result).toEqual([0, 0, 0.5, 3]);
  });

  it("counts the events that happen by a time, those at the time included", () => {
    // WHEN
    const result = [0, 0.25, 1, 2.5, 3].map((time) => eventsBy(events, time));

    // THEN
    expect(result).toEqual([2, 2, 6, 10, 11]);
  });
});

describe("messageStage and noteShown", () => {
  const events: TimelineEvent[] = timelineEvents([waits]);

  it("tells a message not sent yet, on its way and received, a note of the same place in its list aside", () => {
    // WHEN
    const result = [4, 5, 6, 7].map((shown) => messageStage(events, shown, 0, 0));

    // THEN
    expect(result).toEqual(["upcoming", "upcoming", "flying", "received"]);
  });

  it("shows a note from its event on", () => {
    // WHEN
    const result = [4, 5].map((shown) => noteShown(events, shown, 0, 0));

    // THEN
    expect(result).toEqual([false, true]);
  });
});

describe("flightShare", () => {
  it("gives how far a message has gone, from 0 before it is sent to 1 once it is received", () => {
    // GIVEN
    const message = { from: "C", to: "S", text: "x", at: 1, takes: 2 };

    // WHEN
    const result = [0, 1, 2, 3, 4].map((time) => flightShare(message, time));

    // THEN
    expect(result).toEqual([0, 0, 0.5, 1, 1]);
  });
});
