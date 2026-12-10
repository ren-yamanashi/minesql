import { describe, expect, it } from "vite-plus/test";
import type { FlowGroup } from "../extract/process-flows.ts";
import type { SequenceDiagram } from "../extract/sequence-diagram.ts";
import type { ProcessSequence } from "../extract/sequences.ts";
import { flowsWithBadges } from "./badges.ts";
import { renamedParticipants, withParticipants } from "./participants.ts";
import { groupSequences } from "./sequences.ts";

const diagram: SequenceDiagram = {
  participants: [
    { id: "T", name: "トランザクション" },
    { id: "L", name: "一覧" },
    { id: "K", name: "行ロック" },
    { id: "R", name: "redo ログ" },
  ],
  boxes: [{ name: "ストレージエンジン", participants: ["T", "L", "K"] }],
  nodes: [
    { kind: "message", from: "T", to: "L", text: "一覧から外す", reply: false },
    {
      kind: "block",
      block: "opt",
      branches: [
        { label: "書き込んだ", nodes: [{ kind: "message", from: "T", to: "K", text: "解放する", reply: false }] },
      ],
    },
    { kind: "note", over: ["T", "L"], text: "外した後" },
    { kind: "message", from: "T", to: "R", text: "同期する", reply: false },
  ],
};

const sequence: ProcessSequence = { id: "a.md#コミット", at: 3, diagram };

const groups = (sequences: ProcessSequence[]): FlowGroup[] => [
  { flows: [], unread: [], sequences, unreadSequences: [], states: [], unreadStates: [] },
];

describe("renamedParticipants", () => {
  it("draws a participant by the name given to it, leaving the others as the diagram names them", () => {
    // WHEN
    const result = renamedParticipants(diagram, { 行ロック: "ロック" });

    // THEN
    expect(result.participants).toEqual([
      { id: "T", name: "トランザクション" },
      { id: "L", name: "一覧" },
      { id: "K", name: "ロック" },
      { id: "R", name: "redo ログ" },
    ]);
    expect(result.nodes).toEqual(diagram.nodes);
    expect(result.boxes).toEqual(diagram.boxes);
  });

  it("draws the participants given one name as the first of them, their messages to each other as to itself", () => {
    // WHEN
    const result = renamedParticipants(diagram, { 一覧: "トランザクション" });

    // THEN
    expect(result).toEqual({
      participants: [
        { id: "T", name: "トランザクション" },
        { id: "K", name: "行ロック" },
        { id: "R", name: "redo ログ" },
      ],
      boxes: [{ name: "ストレージエンジン", participants: ["T", "K"] }],
      nodes: [
        { kind: "message", from: "T", to: "T", text: "一覧から外す", reply: false },
        diagram.nodes[1],
        { kind: "note", over: ["T"], text: "外した後" },
        diagram.nodes[3],
      ],
    });
  });

  it("puts the participants renamed to one name at the place of the first of them in the diagram", () => {
    // WHEN
    const result = renamedParticipants(diagram, { トランザクション: "ロック", 行ロック: "ロック" });

    // THEN
    expect(result.participants).toEqual([
      { id: "T", name: "ロック" },
      { id: "L", name: "一覧" },
      { id: "R", name: "redo ログ" },
    ]);
    expect(result.nodes[1]).toEqual({
      kind: "block",
      block: "opt",
      branches: [
        { label: "書き込んだ", nodes: [{ kind: "message", from: "T", to: "T", text: "解放する", reply: false }] },
      ],
    });
  });
});

describe("withParticipants", () => {
  it("renames the participants of the sequence diagrams the texts name, leaving the others as they are", () => {
    // GIVEN: input(FlowGroup[])
    const other: ProcessSequence = { id: "b.md#処理の流れ", at: 9, diagram };

    // WHEN
    const result = withParticipants(groups([sequence, other]), { "a.md#コミット": { 行ロック: "ロック" } }, "storage");

    // THEN
    expect(result[0]?.sequences[0]?.diagram.participants.map((participant) => participant.name)).toEqual([
      "トランザクション",
      "一覧",
      "ロック",
      "redo ログ",
    ]);
    expect(result[0]?.sequences[1]).toBe(other);
  });

  it("lets badges name a participant by the name the page draws it by", () => {
    // GIVEN: input(FlowGroup[])
    const renamed = withParticipants(groups([sequence]), { "a.md#コミット": { 行ロック: "ロック" } }, "storage");
    const flows = renamed.map((group) => ({ flows: [], sequences: groupSequences(group, {}, []) }));

    // WHEN
    const result = flowsWithBadges(
      flows,
      { "a.md#コミット": [{ after: "同期する", participant: "ロック", badge: "解放済み" }] },
      "storage",
    );

    // THEN
    expect(result[0]?.sequences?.[0]?.nodes[3]).toEqual({
      ...diagram.nodes[3],
      badges: [{ participant: "K", badge: "解放済み" }],
    });
  });

  it("returns the groups as they are without participants", () => {
    // GIVEN: input(FlowGroup[])
    const given = groups([sequence]);

    // WHEN
    const result = withParticipants(given, undefined, "storage");

    // THEN
    expect(result[0]?.sequences[0]).toBe(sequence);
  });

  it("fails on a diagram that is not a sequence diagram of the specification on the page, and a participant it does not have", () => {
    // GIVEN: input(participants)
    const participants = {
      "a.md#コミット": { 行ロック: "ロック", 一覧表: "トランザクション" },
      "storage/transaction/commit-read-only.md": { 行ロック: "ロック" },
    };

    // WHEN
    const result = () => withParticipants(groups([sequence]), participants, "storage");

    // THEN
    expect(result).toThrow(
      [
        "the texts do not match the specification:",
        "storage participants: storage/transaction/commit-read-only.md is not a sequence diagram of the specification on the page",
        "storage participants a.md#コミット: 一覧表 is not a participant of the diagram",
      ].join("\n"),
    );
  });
});
