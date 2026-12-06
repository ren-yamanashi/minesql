import { describe, expect, it } from "vite-plus/test";
import { mermaidNodes } from "./mermaid-nodes.ts";

describe("mermaidNodes", () => {
  it("returns subgraphs and nodes of every shape with their quoted labels, once each", () => {
    const source = [
      "flowchart TB",
      '    subgraph server["サーバー"]',
      '        conn["コネクションハンドラー"]',
      '        exec{"SQL コマンドが DML か"}',
      '        engine[("ストレージエンジン")]',
      "    end",
      '    subgraph acl ["ACL"]',
      '        U["アカウント<br/>(行)"]',
      "    end",
      '    client -->|"メッセージ"| conn',
      '    exec -- "YES" --> D["ディスパッチャ"]',
      '    conn -->|"x"| U["別のラベル"]',
    ].join("\n");
    expect(mermaidNodes(source)).toEqual([
      { id: "server", label: "サーバー", kind: "cluster" },
      { id: "conn", label: "コネクションハンドラー", kind: "node" },
      { id: "exec", label: "SQL コマンドが DML か", kind: "node" },
      { id: "engine", label: "ストレージエンジン", kind: "node" },
      { id: "acl", label: "ACL", kind: "cluster" },
      { id: "U", label: "アカウント<br/>(行)", kind: "node" },
      { id: "D", label: "ディスパッチャ", kind: "node" },
    ]);
  });
});
