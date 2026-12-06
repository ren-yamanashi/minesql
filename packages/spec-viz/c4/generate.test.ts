import { fileURLToPath } from "node:url";
import { LikeC4 } from "likec4";
import { describe, expect, it } from "vite-plus/test";
import { displayLabel } from "../extract/labels.ts";
import { specData } from "../extract/spec-data.ts";
import type { SpecData } from "../extract/types.ts";
import { printDsl } from "./dsl.ts";
import { c4Model } from "./generate.ts";
import { moreViewId } from "./module-view.ts";
import type { C4Model } from "./types.ts";

const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
const spec: SpecData = await specData(specRoot);

const layout = async (model: C4Model) =>
  (await LikeC4.fromSource(printDsl(model), { printErrors: false })).layoutedModel();
const included = (model: C4Model, viewId: string) =>
  model.views.find((view) => view.id === viewId)?.include.map((entry) => entry.fqn) ?? [];

describe("c4Model", () => {
  it("makes a model LikeC4 can read from docs/specification", async () => {
    // WHEN
    const likec4 = await LikeC4.fromSource(printDsl(c4Model(spec)), { printErrors: false });

    // THEN
    expect(likec4.getErrors()).toEqual([]);
  });

  it("makes the views of the overview and of each module, with a color for each module", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(model.views.map((view) => view.id)).toEqual([
      "index",
      ...spec.modules.flatMap((module) => [
        module.slug,
        ...(module.moreFlowcharts ?? []).map((_more, index) => moreViewId(module.slug, index)),
      ]),
    ]);
    expect(Object.keys(model.colors)).toEqual(spec.modules.map((module) => `m_${module.slug}`));
  });

  it("draws in each view only the relations of its own diagram, neither joined nor derived from other relations", async () => {
    // WHEN
    const model = c4Model(spec);
    const layouted = await layout(model);

    // THEN
    const squeeze = (text: string | null | undefined) => text?.replace(/\s/g, "");
    for (const view of model.views) {
      const own = model.relations.filter((relation) => relation.tag === view.tag);
      const edges = layouted.view(view.id as never).$view.edges;
      expect(edges.map((edge) => squeeze(edge.label)).sort(), view.id).toEqual(
        own.map((relation) => squeeze(relation.title)).sort(),
      );
    }
  });

  it("takes the names of the relations from the labels of the diagram's arrows", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    const flowcharts = [
      { tag: "overview", flowchart: spec.overview },
      ...spec.modules.flatMap((module) => [
        { tag: `v_${module.slug}`, flowchart: module.flowchart },
        ...(module.moreFlowcharts ?? []).map((more, index) => ({
          tag: `v_${moreViewId(module.slug, index)}`,
          flowchart: more.flowchart,
        })),
      ]),
    ];
    for (const { tag, flowchart } of flowcharts) {
      const labels = (flowchart?.edges ?? []).map((edge) => edge.label && displayLabel(edge.label));
      for (const relation of model.relations.filter((candidate) => candidate.tag === tag)) {
        const titles = relation.bidirectional ? (relation.title?.split(" / ") ?? []) : [relation.title];
        for (const title of titles) expect(labels).toContain(title);
      }
    }
  });

  it("joins a round trip of the overview into a two-way relation in the direction of the way there", () => {
    // GIVEN: output([string, string | undefined][])
    const expected: [string, string | undefined][] = [
      ["client <-> server.conn", "メッセージ (X Protocol)"],
      ["server.conn <-> server.dispatcher", "認証後のメッセージ / レスポンス"],
      ["server.dispatcher <-> server.session", "ステートメント / 実行結果"],
    ];

    // WHEN
    const model = c4Model(spec);

    // THEN
    const bidirectional = model.relations.filter((relation) => relation.bidirectional);
    expect(bidirectional.map((relation) => [relation.id, relation.title])).toEqual(expected);
  });

  it("joins a decision of the overview into one relation for each branch", () => {
    // GIVEN: output([string, string | undefined][])
    const expected: [string, string | undefined][] = [
      ["server.session.prepare -> server.dict", "定義の参照"],
      ["server.session.prepare -> server.session.optimizer", "YES"],
      ["server.session.prepare -> server.dict (2)", "NO (DDL)"],
      ["server.session.prepare -> server.engine", "NO (トランザクション制御)"],
      ["server.session.prepare -> server.conn", "NO (KILL)"],
      ["server.session.prepare -> server.acl", "NO (アカウント操作)"],
    ];

    // WHEN
    const model = c4Model(spec);

    // THEN
    const fromPrepare = model.relations.filter(
      (relation) => relation.tag === "overview" && relation.source === "server.session.prepare",
    );
    expect(fromPrepare.map((relation) => [relation.id, relation.title])).toEqual(expected);
  });

  it("lays out only the KILL relation backward on the overview, with the client at the top and the storage engine at the bottom", async () => {
    // GIVEN: output(string[])
    const expected = ["server.session.prepare -> server.conn"];

    // WHEN
    const model = c4Model(spec);
    const view = (await layout(model)).view("index" as never).$view;

    // THEN
    const backward = model.relations.filter((relation) => relation.tag === "overview" && relation.laidOutBackward);
    expect(backward.map((relation) => relation.id)).toEqual(expected);
    const leaves = view.nodes.filter((node) => node.children.length === 0);
    const ys = leaves.map((node) => node.y);
    expect(leaves.find((node) => node.id === "client")?.y).toBe(Math.min(...ys));
    expect(leaves.find((node) => node.id === "server.engine")?.y).toBe(Math.max(...ys));
    expect(ys.filter((y) => y === Math.max(...ys))).toHaveLength(1);
  });

  it("draws the client as a person and the storage engine as a cylinder", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(model.elements.find((element) => element.fqn === "client")?.kind).toBe("actor");
    expect(model.elements.find((element) => element.fqn === "server.engine")?.shape).toBe("cylinder");
  });

  it("puts a part that the internal session's list of parts assigns to another module into that module", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(included(model, "session")).toEqual(
      expect.arrayContaining(["server.session", "server.dict", "server.dict.dc", "server.dispatcher.g"]),
    );
  });

  it("makes the command dispatcher's subgraph 「セッション」 a grouping and 「接続」 an external element", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    const grouping = model.elements.find((element) => element.fqn === "server.dispatcher.s");
    expect(grouping).toMatchObject({ kind: "grouping", title: "セッション" });
    expect(included(model, "dispatcher")).toContain("ext_c");
  });

  it("makes a view of the storage engine for each diagram of the relations of its parts, with only the parts in the diagram", () => {
    // GIVEN: output(string[])
    const first = ["bd", "pg", "bp", "bt", "rd", "ud", "lk", "tx"].map((id) => `server.engine.${id}`);
    const second = ["rc", "dd", "pg", "bp", "bt", "rd", "ud", "tx"].map((id) => `server.engine.${id}`);

    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(included(model, "parser")).toHaveLength(5);
    expect(included(model, "storage")).toEqual(["server.engine", ...first]);
    expect(included(model, "storage_2")).toEqual(["server.engine", ...second]);
    expect(model.views.find((view) => view.id === "storage")?.title).toBe("行の読み書きとコミット");
    expect(model.views.find((view) => view.id === "storage_2")).toMatchObject({
      title: "起動・リカバリと DDL",
      page: "storage",
    });
    expect(model.views.find((view) => view.id === "storage_2")?.of).toBeUndefined();
  });

  it("an element of a module on the overview opens the module's view", async () => {
    // WHEN
    const model = c4Model(spec);
    const layouted = await layout(model);

    // THEN
    const index = layouted.view("index" as never).$view;
    for (const module of spec.modules) {
      const of = model.views.find((view) => view.id === module.slug)?.of;
      expect(index.nodes.find((candidate) => candidate.id === of)?.navigateTo, module.slug).toBe(module.slug);
    }
  });
});
