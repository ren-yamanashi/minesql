import { describe, expect, it } from "vite-plus/test";
import { moduleEntries, overview } from "./overview.ts";

const readme = [
  "# 仕様",
  "## 全体像",
  "```mermaid",
  "flowchart TB",
  '    client["クライアント"]',
  '    subgraph session["内部セッション"]',
  '        parser["SQL パーサー"]',
  "    end",
  '    client -->|"メッセージ"| parser',
  "```",
  "## モジュール",
  "| モジュール | 役割 | 仕様 |",
  "| --- | --- | --- |",
  "| プロトコル | 規約を定める | [001_protocol/](./001_protocol/README.md) |",
  "| 内部セッション | 実行する。<br/>また、状態を保持する | [004_session/](./004_session/README.md) |",
  "| SQL パーサー | 解析する | `005_parser/` |",
].join("\n");

describe("moduleEntries", () => {
  it("reads the name, the role split at <br/>, and the directory from a link or a code span", () => {
    expect(moduleEntries(readme)).toEqual([
      { name: "プロトコル", description: ["規約を定める"], dir: "001_protocol" },
      {
        name: "内部セッション",
        description: ["実行する。", "また、状態を保持する"],
        dir: "004_session",
      },
      { name: "SQL パーサー", description: ["解析する"], dir: "005_parser" },
    ]);
  });

  it("throws when the README has no module table section", () => {
    expect(() => moduleEntries("# 仕様")).toThrow("モジュール");
  });
});

describe("overview", () => {
  it("describes the nodes named after a module by its role and maps them to the module", () => {
    const entries = moduleEntries(readme);
    const { diagram, modulesByNode } = overview(readme, entries);
    expect(diagram.nodes).toEqual([
      { id: "client", label: "クライアント", kind: "node", description: [] },
      {
        id: "session",
        label: "内部セッション",
        kind: "cluster",
        description: ["実行する。", "また、状態を保持する"],
      },
      { id: "parser", label: "SQL パーサー", kind: "node", description: ["解析する"] },
    ]);
    expect([...modulesByNode].map(([id, entry]) => [id, entry.dir])).toEqual([
      ["session", "004_session"],
      ["parser", "005_parser"],
    ]);
  });

  it("does not add the modules that the diagram does not show", () => {
    const { diagram } = overview(readme, moduleEntries(readme));
    expect(diagram.nodes.map((node) => node.label)).not.toContain("プロトコル");
  });
});
