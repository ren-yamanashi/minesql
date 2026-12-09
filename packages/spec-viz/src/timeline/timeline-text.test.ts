import { describe, expect, it } from "vite-plus/test";
import type { TimelineModel } from "../../extract/timeline-model.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import { eventText, timelineText } from "./timeline-text.ts";

const words: UiTexts["timeline"] = {
  diagram: "Timeline",
  figure: "Timeline: {title}",
  hint: "",
  event: "Event {n} of {count}",
  end: "End",
  announce: "{status}: {event}",
  sent: "{flow}: {from} sends {text} to {to}",
  received: "{flow}: {to} receives {text}",
  noted: "{flow}: {text}",
  flow: "{title}",
  message: "{from} to {to}: {text} ({at} to {received})",
  note: "Note at {at}: {text}",
  ends: "Ends at {at}",
};

const timeline: TimelineModel = {
  participants: ["C", "S"],
  flows: [
    {
      title: "待つ",
      messages: [
        { from: "S", to: "C", text: "応答", at: 1, takes: 1 },
        { from: "C", to: "S", text: "要求", at: 0, takes: 1 },
      ],
      notes: [{ at: 0.5, text: "待つ間" }],
    },
  ],
};

describe("eventText", () => {
  it("tells what is sent, what is received and the note of an event, with its flow", () => {
    // GIVEN
    const events = [
      { flow: 0, kind: "send" as const, index: 1, time: 0 },
      { flow: 0, kind: "receive" as const, index: 0, time: 2 },
      { flow: 0, kind: "note" as const, index: 0, time: 0.5 },
    ];

    // WHEN
    const result = events.map((event) => eventText(timeline, event, words));

    // THEN
    expect(result).toEqual(["待つ: C sends 要求 to S", "待つ: C receives 応答", "待つ: 待つ間"]);
  });
});

describe("timelineText", () => {
  it("lists each flow's messages and notes in the order of time, then where it ends", () => {
    // WHEN
    const result = timelineText(timeline, words);

    // THEN
    expect(result).toEqual([
      {
        heading: "待つ",
        items: [
          { key: "message 1", text: "C to S: 要求 (0 to 1)", children: [] },
          { key: "note 0", text: "Note at 0.5: 待つ間", children: [] },
          { key: "message 0", text: "S to C: 応答 (1 to 2)", children: [] },
          { key: "end", text: "Ends at 2", children: [] },
        ],
      },
    ]);
  });
});
