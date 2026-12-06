import { describe, expect, it } from "vite-plus/test";
import { parseDrawnFlowchart, parseFlowchart } from "./flowchart.ts";
import type { Flowchart } from "./types.ts";

describe("parseFlowchart", () => {
  it("reads vertices with their shapes, arrows with their labels, and subgraphs with the elements inside", async () => {
    // GIVEN: input(string)
    const source: string = [
      "flowchart LR",
      '    client["クライアント<br/>(MySQL Shell)"]',
      '    subgraph server["サーバー"]',
      '        exec{"DML か"}',
      '        engine[("ストレージエンジン")]',
      "    end",
      '    client -->|"メッセージ"| exec',
      '    exec -- "YES" --> engine',
      "    server --> client",
    ].join("\n");

    // GIVEN: output(Flowchart)
    const expected: Flowchart = {
      direction: "LR",
      vertices: [
        { id: "client", label: "クライアント<br>(MySQL Shell)", shape: "box" },
        { id: "exec", label: "DML か", shape: "diamond" },
        { id: "engine", label: "ストレージエンジン", shape: "cylinder" },
      ],
      edges: [
        { from: "client", to: "exec", label: "メッセージ" },
        { from: "exec", to: "engine", label: "YES" },
        { from: "server", to: "client" },
      ],
      subgraphs: [{ id: "server", label: "サーバー", members: ["exec", "engine"] }],
    };

    // WHEN
    const result = await parseFlowchart(source);

    // THEN
    expect(result).toEqual(expected);
  });

  it("reads TD as top to bottom", async () => {
    // WHEN
    const result = await parseFlowchart('flowchart TD\n    A["a"]');

    // THEN
    expect(result.direction).toBe("TB");
  });

  it("leaves no browser globals behind", async () => {
    // WHEN
    await parseFlowchart('flowchart TD\n    A["a"]');

    // THEN
    expect("window" in globalThis).toBe(false);
    expect("document" in globalThis).toBe(false);
  });

  it("rejects text mermaid cannot read", async () => {
    // WHEN
    // THEN
    await expect(parseFlowchart("flowchart TD\n    A[")).rejects.toThrow();
  });
});

describe("parseDrawnFlowchart", () => {
  it("reads, for each arrow, the ID of the arrow mermaid draws, in the order of the arrows", async () => {
    // GIVEN: input(string)
    const source: string = ["flowchart TD", "    A --> B", '    A -- "もう 1 本" --> B', "    B --> B"].join("\n");

    // WHEN
    const result = await parseDrawnFlowchart(source);

    // THEN
    expect(result.edgeIds).toEqual(["L_A_B_0", "L_A_B_2", "L_B_B_0"]);
    expect(result.flowchart.edges).toEqual([
      { from: "A", to: "B" },
      { from: "A", to: "B", label: "もう 1 本" },
      { from: "B", to: "B" },
    ]);
  });
});
