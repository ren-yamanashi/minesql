import { describe, expect, it } from "vite-plus/test";
import { flowsWithBadges, withBadges } from "./badges.ts";
import type { PageFlowGroup } from "./flows.ts";
import type { PageSequence } from "./sequences.ts";

const sequence: PageSequence = {
  id: "a.md#処理の流れ",
  title: "",
  at: 3,
  participants: [
    { id: "S", name: "セッション" },
    { id: "I", name: "内部セッション" },
  ],
  boxes: [],
  nodes: [
    { kind: "message", from: "S", to: "I", text: "切り替える", reply: false },
    {
      kind: "block",
      block: "alt",
      branches: [
        { label: "成功", nodes: [{ kind: "message", from: "S", to: "I", text: "戻す", reply: false }] },
        { label: "失敗", nodes: [{ kind: "note", over: ["S"], text: "戻す" }] },
      ],
    },
  ],
};

describe("withBadges", () => {
  it("puts each badge on the messages with its text, inside blocks too, naming the participant by its id", () => {
    // WHEN
    const result = withBadges(sequence, [
      { after: "切り替える", participant: "内部セッション", badge: "システム" },
      { after: "戻す", participant: "内部セッション", badge: "アカウント" },
    ]);

    // THEN
    expect(result.unmatched).toEqual([]);
    expect(result.sequence.nodes).toEqual([
      { ...sequence.nodes[0], badges: [{ participant: "I", badge: "システム" }] },
      {
        kind: "block",
        block: "alt",
        branches: [
          {
            label: "成功",
            nodes: [
              {
                kind: "message",
                from: "S",
                to: "I",
                text: "戻す",
                reply: false,
                badges: [{ participant: "I", badge: "アカウント" }],
              },
            ],
          },
          { label: "失敗", nodes: [{ kind: "note", over: ["S"], text: "戻す" }] },
        ],
      },
    ]);
  });

  it("returns the badges whose message or participant the diagram does not have, leaving the messages as they are", () => {
    // WHEN
    const result = withBadges(sequence, [
      { after: "切り替えた", participant: "内部セッション", badge: "システム" },
      { after: "切り替える", participant: "外部セッション", badge: "システム" },
    ]);

    // THEN
    expect(result.unmatched).toEqual(["内部セッション after 切り替えた", "外部セッション after 切り替える"]);
    expect(result.sequence).toEqual(sequence);
  });
});

describe("flowsWithBadges", () => {
  const groups: PageFlowGroup[] = [{ flows: [], sequences: [sequence] }, { flows: [] }];

  it("puts the badges on the sequence they are keyed by, leaving the groups without sequences as they are", () => {
    // WHEN
    const result = flowsWithBadges(
      groups,
      { "a.md#処理の流れ": [{ after: "切り替える", participant: "内部セッション", badge: "システム" }] },
      "connection/authentication",
    );

    // THEN
    expect(result[0]?.sequences?.[0]?.nodes[0]).toEqual({
      ...sequence.nodes[0],
      badges: [{ participant: "I", badge: "システム" }],
    });
    expect(result[1]).toEqual({ flows: [] });
  });

  it("returns the flows as they are without badges", () => {
    // WHEN
    const result = flowsWithBadges(groups, undefined, "connection");

    // THEN
    expect(result).toEqual(groups);
  });

  it("rejects listing every badge of a message not in its sequence and every sequence the page does not draw", () => {
    // WHEN
    const run = () =>
      flowsWithBadges(
        groups,
        {
          "a.md#処理の流れ": [{ after: "切り替えた", participant: "内部セッション", badge: "システム" }],
          "a.md#ない": [],
        },
        "connection/authentication",
      );

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "connection/authentication badges: a.md#ない is not a sequence of the page",
        "connection/authentication badges: a.md#処理の流れ has no message for 内部セッション after 切り替えた",
      ].join("\n"),
    );
  });
});
