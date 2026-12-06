import { fileURLToPath } from "node:url";
import { LikeC4 } from "likec4";
import { describe, expect, it } from "vite-plus/test";
import { displayLabel } from "../extract/labels.ts";
import { specData } from "../extract/spec-data.ts";
import { printDsl } from "./dsl.ts";
import { c4Model } from "./generate.ts";

// The real specification is the input: these tests fail when the specification changes in a way the site cannot draw.
const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
const spec = await specData(specRoot);
const model = c4Model(spec);
const likec4 = await LikeC4.fromSource(printDsl(model), { printErrors: false });
const layouted = await likec4.layoutedModel();
const viewOf = (id: string) => model.views.find((view) => view.id === id);
const included = (id: string) => viewOf(id)?.include.map((entry) => entry.fqn) ?? [];

describe("c4Model of docs/specification", () => {
  it("is a valid LikeC4 model", () => {
    expect(likec4.getErrors()).toEqual([]);
  });

  it("has the overview and a view for each module, each module with its color", () => {
    expect(model.views.map((view) => view.id)).toEqual(["index", ...spec.modules.map((module) => module.slug)]);
    expect(Object.keys(model.colors)).toEqual(spec.modules.map((module) => `m_${module.slug}`));
  });

  it("draws in every view exactly the relations of its own flowchart, none merged and none derived", () => {
    for (const view of model.views) {
      const own = model.relations.filter((relation) => relation.tag === view.tag);
      const edges = layouted.view(view.id as never).$view.edges;
      // LikeC4 wraps the labels: compared without whitespace.
      const squeeze = (text: string | null | undefined) => text?.replace(/\s/g, "");
      expect(edges.map((edge) => squeeze(edge.label)).sort(), view.id).toEqual(
        own.map((relation) => squeeze(relation.title)).sort(),
      );
    }
  });

  it("takes every relation title from the flowchart's arrows", () => {
    for (const module of spec.modules) {
      const labels = (module.flowchart?.edges ?? []).map((edge) => edge.label && displayLabel(edge.label));
      for (const relation of model.relations.filter((candidate) => candidate.tag === `v_${module.slug}`)) {
        expect(labels).toContain(relation.title);
      }
    }
  });

  it("joins the overview's decision into one relation for each branch", () => {
    const fromPrepare = model.relations.filter(
      (relation) => relation.tag === "overview" && relation.source === "server.session.prepare",
    );
    expect(fromPrepare.map((relation) => [relation.target, relation.title])).toEqual([
      ["server.dict", "定義の参照"],
      ["server.session.optimizer", "DML"],
      ["server.dict", "DDL"],
      ["server.engine", "トランザクション制御"],
      ["server.conn", "KILL"],
      ["server.acl", "アカウント操作"],
    ]);
  });

  it("draws the client as a person and the storage engine as a cylinder", () => {
    expect(model.elements.find((element) => element.fqn === "client")?.kind).toBe("actor");
    expect(model.elements.find((element) => element.fqn === "server.engine")?.shape).toBe("cylinder");
  });

  it("puts the parts the internal session's list notes as another module's into that module", () => {
    expect(included("session")).toEqual(
      expect.arrayContaining(["server.session", "server.dict", "server.dict.dc", "server.dispatcher.g"]),
    );
  });

  it("draws the dispatcher's 「セッション」 subgraph as a grouping and its 「接続」 as an external element", () => {
    const grouping = model.elements.find((element) => element.fqn === "server.dispatcher.s");
    expect(grouping).toMatchObject({ kind: "grouping", title: "セッション" });
    expect(included("dispatcher")).toContain("ext_c");
  });

  it("lists the parts of the modules without a flowchart", () => {
    expect(included("parser")).toHaveLength(5);
    expect(included("storage")).toHaveLength(11);
  });

  it("opens each module's view from the module's element in the overview", () => {
    const index = layouted.view("index" as never).$view;
    for (const module of spec.modules) {
      const node = index.nodes.find((candidate) => candidate.id === viewOf(module.slug)?.of);
      expect(node?.navigateTo, module.slug).toBe(module.slug);
    }
  });
});
