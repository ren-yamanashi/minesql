import { fileURLToPath } from "node:url";
import { LikeC4 } from "likec4";
import { describe, expect, it } from "vite-plus/test";
import { displayLabel } from "../extract/labels.ts";
import { specData } from "../extract/spec-data.ts";
import type { SpecData } from "../extract/types.ts";
import { printDsl } from "./dsl.ts";
import { c4Model } from "./generate.ts";
import type { C4Model } from "./types.ts";

const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
const spec: SpecData = await specData(specRoot);

const layout = async (model: C4Model) =>
  (await LikeC4.fromSource(printDsl(model), { printErrors: false })).layoutedModel();
const included = (model: C4Model, viewId: string) =>
  model.views.find((view) => view.id === viewId)?.include.map((entry) => entry.fqn) ?? [];

describe("c4Model", () => {
  it("docs/specification から LikeC4 が読めるモデルを作る", async () => {
    // WHEN
    const likec4 = await LikeC4.fromSource(printDsl(c4Model(spec)), { printErrors: false });

    // THEN
    expect(likec4.getErrors()).toEqual([]);
  });

  it("全体像と各モジュールのビューを作り、モジュールごとに色を持つ", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(model.views.map((view) => view.id)).toEqual(["index", ...spec.modules.map((module) => module.slug)]);
    expect(Object.keys(model.colors)).toEqual(spec.modules.map((module) => `m_${module.slug}`));
  });

  it("各ビューに、自分の図の関係だけを、まとめず、ほかの関係から導かずに描く", async () => {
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

  it("関係の名前を図の矢印のラベルから取る", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    const flowcharts = [
      { tag: "overview", flowchart: spec.overview },
      ...spec.modules.map((module) => ({ tag: `v_${module.slug}`, flowchart: module.flowchart })),
    ];
    for (const { tag, flowchart } of flowcharts) {
      const labels = (flowchart?.edges ?? []).map((edge) => edge.label && displayLabel(edge.label));
      for (const relation of model.relations.filter((candidate) => candidate.tag === tag)) {
        const titles = relation.bidirectional ? (relation.title?.split(" / ") ?? []) : [relation.title];
        for (const title of titles) expect(labels).toContain(title);
      }
    }
  });

  it("全体像の往復を、行きの向きの両向きの関係にまとめる", () => {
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

  it("全体像の判定を、分岐ごとに 1 本の関係にまとめる", () => {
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

  it("全体像では KILL の関係だけを逆向きに配置し、クライアントを一番上、ストレージエンジンを一番下に置く", async () => {
    // GIVEN: output(string[])
    const expected = ["server.session.prepare -> server.conn"];

    // WHEN
    const model = c4Model(spec);
    const view = (await layout(model)).view("index" as never).$view;

    // THEN
    const backward = model.relations.filter((relation) => relation.laidOutBackward);
    expect(backward.map((relation) => relation.id)).toEqual(expected);
    const leaves = view.nodes.filter((node) => node.children.length === 0);
    const ys = leaves.map((node) => node.y);
    expect(leaves.find((node) => node.id === "client")?.y).toBe(Math.min(...ys));
    expect(leaves.find((node) => node.id === "server.engine")?.y).toBe(Math.max(...ys));
    expect(ys.filter((y) => y === Math.max(...ys))).toHaveLength(1);
  });

  it("クライアントを人、ストレージエンジンを円柱で描く", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(model.elements.find((element) => element.fqn === "client")?.kind).toBe("actor");
    expect(model.elements.find((element) => element.fqn === "server.engine")?.shape).toBe("cylinder");
  });

  it("内部セッションの部品の一覧がほかのモジュールのものとする部品を、そのモジュールに入れる", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(included(model, "session")).toEqual(
      expect.arrayContaining(["server.session", "server.dict", "server.dict.dc", "server.dispatcher.g"]),
    );
  });

  it("コマンドディスパッチャの「セッション」の subgraph を枠に、「接続」を外部の要素にする", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    const grouping = model.elements.find((element) => element.fqn === "server.dispatcher.s");
    expect(grouping).toMatchObject({ kind: "grouping", title: "セッション" });
    expect(included(model, "dispatcher")).toContain("ext_c");
  });

  it("図のないモジュールでは、部品の一覧を並べる", () => {
    // WHEN
    const model = c4Model(spec);

    // THEN
    expect(included(model, "parser")).toHaveLength(5);
    expect(included(model, "storage")).toHaveLength(11);
  });

  it("全体像のモジュールの要素から、そのモジュールのビューに移れる", async () => {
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
