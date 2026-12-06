import { describe, expect, it } from "vite-plus/test";
import type { Flowchart, ModuleSpec } from "../extract/types.ts";
import { ElementRegistry } from "./elements.ts";
import { buildOverview } from "./overview.ts";

const module = (name: string, slug: string, overviewId: string): ModuleSpec => ({
  entry: { name, description: `${name}の役割`, dir: `0_${slug}` },
  slug,
  overviewId,
  sources: [],
  parts: [],
});

const overview: Flowchart = {
  direction: "TB",
  vertices: [
    { id: "client", label: "クライアント (MySQL Shell など)", shape: "box" },
    { id: "parser", label: "SQL パーサー", shape: "box" },
    { id: "exec", label: "SQL コマンドが DML か", shape: "diamond" },
    { id: "engine", label: "ストレージエンジン", shape: "cylinder" },
  ],
  edges: [
    { from: "client", to: "parser", label: "メッセージ" },
    { from: "parser", to: "exec", label: "SQL コマンド" },
    { from: "exec", to: "engine", label: "NO (DDL)" },
    { from: "session", to: "client", label: "結果" },
  ],
  subgraphs: [
    { id: "session", label: "内部セッション", members: ["parser", "exec"] },
    { id: "server", label: "サーバー", members: ["session", "engine"] },
  ],
};
const modules = [
  module("内部セッション", "session", "session"),
  module("SQL パーサー", "parser", "parser"),
  module("ストレージエンジン", "storage", "engine"),
];

describe("buildOverview", () => {
  const registry = new ElementRegistry();
  const result = buildOverview(overview, modules, registry);

  it("makes the modules containers, the other subgraph the system and the vertex outside it a person", () => {
    expect(registry.elements).toEqual([
      { fqn: "server", kind: "system", title: "サーバー" },
      {
        fqn: "server.session",
        kind: "container",
        title: "内部セッション",
        description: "内部セッションの役割",
        color: "m_session",
      },
      {
        fqn: "server.session.parser",
        kind: "container",
        title: "SQL パーサー",
        description: "SQL パーサーの役割",
        color: "m_parser",
      },
      {
        fqn: "server.engine",
        kind: "container",
        title: "ストレージエンジン",
        description: "ストレージエンジンの役割",
        color: "m_storage",
        shape: "cylinder",
      },
      { fqn: "client", kind: "actor", title: "クライアント (MySQL Shell など)" },
    ]);
  });

  it("maps each module to its element", () => {
    expect([...result.moduleFqns]).toEqual([
      ["session", "server.session"],
      ["parser", "server.session.parser"],
      ["storage", "server.engine"],
    ]);
  });

  it("joins the decision's arrows and keeps the subgraph's own arrows", () => {
    expect(result.relations).toEqual([
      { source: "client", target: "server.session.parser", title: "メッセージ", tag: "overview" },
      { source: "server.session.parser", target: "server.engine", title: "DDL", tag: "overview" },
      { source: "server.session", target: "client", title: "結果", tag: "overview" },
    ]);
  });

  it("includes every element in the index view, in the flowchart's direction", () => {
    expect(result.view).toEqual({
      id: "index",
      title: "全体像",
      direction: "TB",
      tag: "overview",
      include: ["server", "server.session", "server.session.parser", "server.engine", "client"].map((fqn) => ({ fqn })),
    });
  });
});
