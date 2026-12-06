import { describe, expect, it } from "vite-plus/test";
import { parseFlowchart } from "./flowchart.ts";
import type { Flowchart } from "./types.ts";

describe("parseFlowchart", () => {
  it("頂点を形とともに、矢印をラベルとともに、subgraph を中の要素とともに読む", async () => {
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

  it("TD を上から下として読む", async () => {
    // WHEN
    const result = await parseFlowchart('flowchart TD\n    A["a"]');

    // THEN
    expect(result.direction).toBe("TB");
  });

  it("ブラウザのグローバル変数を残さない", async () => {
    // WHEN
    await parseFlowchart('flowchart TD\n    A["a"]');

    // THEN
    expect("window" in globalThis).toBe(false);
    expect("document" in globalThis).toBe(false);
  });

  it("mermaid が読めない文を拒む", async () => {
    // WHEN
    // THEN
    await expect(parseFlowchart("flowchart TD\n    A[")).rejects.toThrow();
  });
});
