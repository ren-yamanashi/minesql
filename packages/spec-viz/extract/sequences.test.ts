import { describe, expect, it } from "vite-plus/test";
import type { ModelDiagram } from "./models.ts";
import type { SequenceDiagram } from "./sequence-diagram.ts";
import { documentSequences, missingSteps, replacementErrors, sequenceSteps } from "./sequences.ts";

const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");

describe("documentSequences", () => {
  it("reads the sequence diagram of every section, told apart by the heading right above it, and no flowchart", async () => {
    // GIVEN: input(string)
    const markdown: string = [
      "# 文書",
      "",
      "## スレッドモデル",
      "",
      mermaid("sequenceDiagram\n    A->>B: 投入"),
      "## 処理の流れ",
      "",
      mermaid("sequenceDiagram\n    A->>B: 開く"),
      mermaid("flowchart TD\n    X --> Y"),
      "### コミット",
      "",
      mermaid("sequenceDiagram\n    T->>R: 同期"),
      mermaid("sequenceDiagram\n    T->>T: 戻す"),
    ].join("\n");

    // WHEN
    const result = await documentSequences(markdown, "a.md");

    // THEN
    expect(result.sequences.map((sequence) => [sequence.id, sequence.heading, sequence.at])).toEqual([
      ["a.md#スレッドモデル", "スレッドモデル", 5],
      ["a.md#処理の流れ", undefined, 12],
      ["a.md#コミット", "コミット", 24],
      ["a.md#コミット 2", "コミット", 29],
    ]);
    expect(result.unread).toEqual([]);
  });

  it("returns a sequence diagram mermaid cannot read with the reason, without drawing it", async () => {
    // GIVEN: input(string)
    const markdown: string = ["## 処理の流れ", "", "### 起動", "", mermaid("sequenceDiagram\n    alt 閉じない")].join(
      "\n",
    );

    // WHEN
    const result = await documentSequences(markdown, "a.md");

    // THEN
    expect(result.sequences).toEqual([]);
    expect(result.unread.map((sequence) => sequence.id)).toEqual(["a.md#起動"]);
    expect(result.unread[0]?.reason).not.toBe("");
  });
});

const participants = [
  { id: "S", name: "セッション" },
  { id: "G", name: "エンジン" },
];

describe("sequenceSteps", () => {
  it("lists the messages and the notes in the order written, those of every branch of a block in turn, by the names of the participants", () => {
    // GIVEN: input(SequenceDiagram)
    const diagram: SequenceDiagram = {
      participants,
      boxes: [],
      nodes: [
        { kind: "message", from: "S", to: "G", text: "開く", reply: false },
        {
          kind: "block",
          block: "alt",
          branches: [
            { label: "a", nodes: [{ kind: "message", from: "G", to: "G", text: "組む", reply: false }] },
            { label: "b", nodes: [{ kind: "message", from: "G", to: "S", text: "返す", reply: true }] },
          ],
        },
        { kind: "note", over: ["S", "G"], text: "コミット" },
      ],
    };

    // WHEN
    const result = sequenceSteps(diagram);

    // THEN
    expect(result).toEqual([
      "セッション -> エンジン: 開く",
      "エンジン -> エンジン: 組む",
      "エンジン -> セッション: 返す",
      "Note over セッション,エンジン: コミット",
    ]);
  });
});

describe("missingSteps", () => {
  const diagram = (steps: [string, string, string][]): SequenceDiagram => ({
    participants,
    boxes: [],
    nodes: steps.map(([from, to, text]) => ({ kind: "message", from, to, text, reply: false })),
  });

  it("finds none when the other diagram has every step in the same order, with steps of its own between them", () => {
    // GIVEN: input(SequenceDiagram)
    const replaced = diagram([
      ["S", "G", "開く"],
      ["S", "G", "閉じる"],
    ]);
    const by = diagram([
      ["S", "G", "開く"],
      ["G", "G", "組む"],
      ["S", "G", "閉じる"],
    ]);

    // WHEN
    const result = missingSteps(replaced, by);

    // THEN
    expect(result).toEqual([]);
  });

  it("lists a step the other diagram does not have, has between other participants, or has before the step before it", () => {
    // GIVEN: input(SequenceDiagram)
    const replaced = diagram([
      ["S", "G", "開く"],
      ["S", "G", "閉じる"],
      ["G", "S", "返す"],
      ["S", "G", "知らせる"],
    ]);
    const by = diagram([
      ["S", "G", "閉じる"],
      ["S", "G", "開く"],
      ["S", "S", "返す"],
    ]);

    // WHEN
    const result = missingSteps(replaced, by);

    // THEN
    expect(result).toEqual([
      "セッション -> エンジン: 閉じる",
      "エンジン -> セッション: 返す",
      "セッション -> エンジン: 知らせる",
    ]);
  });
});

describe("replacementErrors", () => {
  const header = "sequenceDiagram\n    participant S as セッション\n    participant G as エンジン\n";
  const document = [
    "# 文書",
    "",
    "## 境界",
    "",
    "### 実行",
    "",
    mermaid(`${header}    S->>G: 開く\n    S->>G: 閉じる`),
    "### 起動",
    "",
    mermaid("sequenceDiagram\n    S->>G: 起動する"),
  ].join("\n");
  const read = (path: string) => (path === "m/a.md" ? document : undefined);
  const model = (source: string, replaces: string): ModelDiagram => ({
    id: "m/x.md",
    module: "m",
    from: ["m/a.md#実行"],
    kind: "sequenceDiagram",
    source,
    replaces,
  });

  it("finds none for a model that has every message of the diagram it replaces, and for a model that replaces none", async () => {
    // GIVEN: input(ModelDiagram)
    const replacing = model(`${header}    S->>G: 開く\n    G->>G: 組む\n    S->>G: 閉じる`, "m/a.md#実行");
    const { replaces: _replaces, ...other } = replacing;

    // WHEN
    const result = await replacementErrors([replacing, other], read);

    // THEN
    expect(result).toEqual([]);
  });

  it("names the diagram and each message the model does not have", async () => {
    // GIVEN: input(ModelDiagram)
    const replacing = model(`${header}    S->>G: 開く`, "m/a.md#実行");

    // WHEN
    const result = await replacementErrors([replacing], read);

    // THEN
    expect(result).toEqual(["models/m/x.md replaces m/a.md#実行: the model has no セッション -> エンジン: 閉じる"]);
  });

  it("fails for an id that names no sequence diagram of a section of the model's from", async () => {
    // GIVEN: input(ModelDiagram)
    const source = `${header}    S->>G: 起動する`;
    const models = [model(source, "m/a.md#起動"), model(source, "m/a.md#なし"), model(source, "m/b.md#実行")];

    // WHEN
    const result = await replacementErrors(models, read);

    // THEN
    expect(result).toEqual([
      "models/m/x.md replaces m/a.md#起動: not a sequence diagram of a section of the model's from",
      "models/m/x.md replaces m/a.md#なし: not a sequence diagram of a section of the model's from",
      "models/m/x.md replaces m/b.md#実行: not a sequence diagram of a section of the model's from",
    ]);
  });
});
