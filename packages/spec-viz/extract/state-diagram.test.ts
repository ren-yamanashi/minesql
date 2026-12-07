import { describe, expect, it } from "vite-plus/test";
import { parseStateDiagram, type StateDiagram } from "./state-diagram.ts";

describe("parseStateDiagram", () => {
  it("reads the states, the start and the end, the transitions with their labels as written, and a note with its lines unindented", async () => {
    // GIVEN: input(string)
    const source: string = [
      "stateDiagram-v2",
      "    [*] --> a: 受け付け",
      "    a --> b: X / Y",
      "    b --> b: 再認証 → 処理",
      "    b --> [*]",
      "    note left of b",
      "        一行目の",
      "        二行目",
      "    end note",
    ].join("\n");

    // GIVEN: output(StateDiagram)
    const expected: StateDiagram = {
      states: ["a", "b"],
      start: "root_start",
      end: "root_end",
      transitions: [
        { id: "edge0", from: "root_start", to: "a", label: "受け付け" },
        { id: "edge1", from: "a", to: "b", label: "X / Y" },
        { id: "edge2", from: "b", to: "b", label: "再認証 → 処理" },
        { id: "edge3", from: "b", to: "root_end", label: "" },
      ],
      notes: [{ state: "b", text: "一行目の\n二行目" }],
    };

    // WHEN
    const result = await parseStateDiagram(source);

    // THEN
    expect(result).toEqual(expected);
  });

  it("reads a note on the right of its state as well as one on its left", async () => {
    // GIVEN: input(string)
    const source: string = [
      "stateDiagram-v2",
      "    [*] --> a",
      "    a --> b",
      "    note right of b",
      "        右の注",
      "    end note",
      "    note left of a : 左の注",
    ].join("\n");

    // WHEN
    const result = await parseStateDiagram(source);

    // THEN
    expect(result.notes).toEqual([
      { state: "b", text: "右の注" },
      { state: "a", text: "左の注" },
    ]);
  });

  it("rejects a diagram with a state the site does not draw, naming it", async () => {
    // GIVEN: input(string[])
    const sources: string[] = [
      "stateDiagram-v2\n    state c <<choice>>\n    [*] --> a\n    a --> c\n    c --> b",
      "stateDiagram-v2\n    [*] --> a\n    state a {\n        [*] --> x\n    }",
    ];

    // WHEN
    // THEN
    await expect(parseStateDiagram(sources[0] ?? "")).rejects.toThrow("states the site does not draw: c (choice)");
    await expect(parseStateDiagram(sources[1] ?? "")).rejects.toThrow(
      "states the site does not draw: a (roundedWithTitle)",
    );
  });

  it("rejects a diagram that is not a state diagram", async () => {
    // WHEN
    // THEN
    await expect(parseStateDiagram("flowchart TD\n    A --> B")).rejects.toThrow("not a state diagram");
  });
});
