import { describe, expect, it } from "vite-plus/test";
import { parseFlowchart } from "./flowchart.ts";

describe("parseFlowchart", () => {
  it("reads the vertices with their shapes, the edges with their labels and the subgraphs with their members", async () => {
    const flowchart = await parseFlowchart(
      [
        "flowchart LR",
        '    client["クライアント<br/>(MySQL Shell)"]',
        '    subgraph server["サーバー"]',
        '        exec{"DML か"}',
        '        engine[("ストレージエンジン")]',
        "    end",
        '    client -->|"メッセージ"| exec',
        '    exec -- "YES" --> engine',
        "    server --> client",
      ].join("\n"),
    );
    expect(flowchart).toEqual({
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
    });
  });

  it("reads TD as top to bottom", async () => {
    expect((await parseFlowchart('flowchart TD\n    A["a"]')).direction).toBe("TB");
  });

  it("leaves no browser global behind", async () => {
    await parseFlowchart('flowchart TD\n    A["a"]');
    expect("window" in globalThis).toBe(false);
    expect("document" in globalThis).toBe(false);
  });

  it("rejects a source mermaid cannot parse", async () => {
    await expect(parseFlowchart("flowchart TD\n    A[")).rejects.toThrow();
  });
});
