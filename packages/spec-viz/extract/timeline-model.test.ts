import { describe, expect, it } from "vite-plus/test";
import { flowEnd, flowLabels, parseTimelineModel } from "./timeline-model.ts";

const yaml = (lines: string[]) => lines.join("\n");

describe("parseTimelineModel", () => {
  it("reads the participants and each flow's messages and notes, a message taking 1 when takes is left out", () => {
    // GIVEN
    const source = yaml([
      "timeline:",
      "  participants: [C, S]",
      "  flows:",
      "    - title: 待つ",
      "      messages:",
      "        - { from: C, to: S, text: 要求, at: 0 }",
      "        - { from: S, to: C, text: 応答, at: 1, takes: 2 }",
      "      notes:",
      "        - { at: 1, text: 届いた }",
      "    - title: 待たない",
      "      messages:",
      "        - { from: C, to: S, text: 要求, at: 0.5 }",
    ]);

    // WHEN
    const result = parseTimelineModel(source, "m");

    // THEN
    expect(result).toEqual({
      participants: ["C", "S"],
      flows: [
        {
          title: "待つ",
          messages: [
            { from: "C", to: "S", text: "要求", at: 0, takes: 1 },
            { from: "S", to: "C", text: "応答", at: 1, takes: 2 },
          ],
          notes: [{ at: 1, text: "届いた" }],
        },
        { title: "待たない", messages: [{ from: "C", to: "S", text: "要求", at: 0.5, takes: 1 }], notes: [] },
      ],
    });
  });

  it("lists every mismatch of the participants, the flows, the messages, the notes and the labels", () => {
    // GIVEN
    const source = yaml([
      "timeline:",
      "  participants: [C, C]",
      "  flows:",
      "    - title: a",
      "      messages:",
      "        - { from: C, to: X, text: 外へ, at: 0 }",
      "        - { from: C, to: C, text: 自分へ, at: -1, takes: 0 }",
      "        - { from: C, to: C, text: 同じ高さ, at: 1, takes: 2 }",
      "      notes:",
      "        - { at: 2, text: 重なる }",
      "        - { at: -2, text: 前 }",
      "    - title: a",
      "      messages: [{ from: C, to: C, text: 次, at: 0 }]",
    ]);

    // WHEN
    const read = () => parseTimelineModel(source, "m");

    // THEN
    expect(read).toThrow(
      [
        "m participants: C is named twice",
        "m flows: a is titled twice",
        "m a: the message 外へ: X is not a participant",
        "m a: the message 自分へ: sent to its sender",
        "m a: the message 自分へ: sent before 0",
        "m a: the message 自分へ: takes no time",
        "m a: the message 同じ高さ: sent to its sender",
        "m a: the note 前: placed before 0",
        "m a: the message 同じ高さ and the note 重なる are drawn at one time",
        "m a: the message 次: sent to its sender",
      ].join("\n"),
    );
  });

  it.each([
    [
      "fewer than two participants",
      ["  participants: [C]", "  flows: [{ title: a, messages: [{ from: C, to: C, text: x, at: 0 }] }]"],
      "m participants: fewer than two",
    ],
    ["a key it does not know", ["  participants: [C, S]", "  scale: 2"], "m timeline: unknown keys scale"],
    [
      "a flow without messages",
      ["  participants: [C, S]", "  flows: [{ title: a, messages: [] }]"],
      "m flows 0 messages: not a list with an entry",
    ],
    [
      "a time that is not a number",
      ["  participants: [C, S]", "  flows: [{ title: a, messages: [{ from: C, to: S, text: x, at: 一 }] }]"],
      "m flows 0 messages 0 at: not a number",
    ],
    [
      "a note at the end of its flow",
      [
        "  participants: [C, S]",
        "  flows: [{ title: a, messages: [{ from: C, to: S, text: x, at: 0 }], notes: [{ at: 1, text: y }] }]",
      ],
      "m a: the note y and the end of the flow are drawn at one time",
    ],
    [
      "a note with a key it does not know",
      [
        "  participants: [C, S]",
        "  flows: [{ title: a, messages: [{ from: C, to: S, text: x, at: 0 }], notes: [{ at: 1, text: y, over: C }] }]",
      ],
      "m flows 0 notes 0: unknown keys over",
    ],
  ])("throws on %s", (_, lines, error) => {
    // GIVEN
    const source = yaml(["timeline:", ...lines]);

    // WHEN
    const read = () => parseTimelineModel(source, "m");

    // THEN
    expect(read).toThrow(error);
  });
});

describe("flowLabels", () => {
  it("puts a message's label halfway through its way, a note's at its time and the end's at the last receipt, by time", () => {
    // GIVEN
    const flow = {
      title: "a",
      messages: [
        { from: "C", to: "S", text: "後", at: 2, takes: 1 },
        { from: "C", to: "S", text: "先", at: 0, takes: 2 },
      ],
      notes: [{ at: 1, text: "注" }],
    };

    // WHEN
    const result = flowLabels(flow);

    // THEN
    expect(result).toEqual([
      { time: 1, kind: "message", index: 1, text: "先" },
      { time: 1, kind: "note", index: 0, text: "注" },
      { time: 2.5, kind: "message", index: 0, text: "後" },
      { time: 3, kind: "end", index: 0, text: "" },
    ]);
  });
});

describe("flowEnd", () => {
  it("ends a flow when its last message is received, a note after it aside", () => {
    // GIVEN
    const flow = {
      title: "a",
      messages: [
        { from: "C", to: "S", text: "長い", at: 0, takes: 3 },
        { from: "S", to: "C", text: "後", at: 1, takes: 1 },
      ],
      notes: [{ at: 4, text: "後の注" }],
    };

    // WHEN
    const result = flowEnd(flow);

    // THEN
    expect(result).toBe(3);
  });
});
