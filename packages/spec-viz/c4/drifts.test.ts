import type { LayoutedView } from "likec4/core/types";
import { describe, expect, it } from "vite-plus/test";
import { driftLines } from "./drifts.ts";

const layouted = (fields: Record<string, unknown>) =>
  ({ id: "index", nodes: [], edges: [], ...fields }) as unknown as LayoutedView;

describe("driftLines", () => {
  it("ずれのないビューには何も返さない", () => {
    // GIVEN: input(LayoutedView)
    const manual: LayoutedView = layouted({ nodes: [{ id: "a", title: "A" }] });

    // GIVEN: input(LayoutedView)
    const auto: LayoutedView = layouted({ nodes: [{ id: "a", title: "A" }] });

    // WHEN
    const result = driftLines(manual, auto);

    // THEN
    expect(result).toEqual([]);
  });

  it("足された要素と関係、ずれた要素をモデルの側から、消された要素と関係を手で直した配置の側から並べる", () => {
    // GIVEN: input(LayoutedView)
    const manual: LayoutedView = layouted({
      drifts: ["nodes-added", "nodes-removed", "edges-added", "edges-removed"],
      nodes: [
        { id: "server", title: "サーバー", drifts: ["children-changed"] },
        { id: "server.old", title: "古い要素", drifts: ["removed"] },
      ],
      edges: [{ id: "e2", source: "server.acl", target: "server.engine", label: "永続化", drifts: ["removed"] }],
    });

    // GIVEN: input(LayoutedView)
    const auto: LayoutedView = layouted({
      nodes: [
        { id: "server", title: "サーバー", drifts: ["children-changed"] },
        { id: "server.probe", title: "試し", drifts: ["added"] },
      ],
      edges: [{ id: "e1", source: "server.probe", target: "server.engine", label: "試しの関係", drifts: ["added"] }],
    });

    // WHEN
    const result = driftLines(manual, auto);

    // THEN
    expect(result).toEqual([
      "children-changed: element server 'サーバー'",
      "added: element server.probe '試し'",
      "removed: element server.old '古い要素'",
      "added: relation server.probe -> server.engine '試しの関係'",
      "removed: relation server.acl -> server.engine '永続化'",
    ]);
  });

  it("要素と関係に印がなくビューだけがずれていれば、ビューのずれを返す", () => {
    // GIVEN: input(LayoutedView)
    const manual: LayoutedView = layouted({ drifts: ["type-changed"] });

    // GIVEN: input(LayoutedView)
    const auto: LayoutedView = layouted({});

    // WHEN
    const result = driftLines(manual, auto);

    // THEN
    expect(result).toEqual(["type-changed: view index"]);
  });
});
