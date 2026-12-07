import { describe, expect, it } from "vite-plus/test";
import { withJourneys } from "./journey.ts";
import type { C4Model, C4View } from "./types.ts";

const model: C4Model = {
  colors: { m_conn: "#2f6bd8", m_dispatcher: "#7a4cd9" },
  elements: [
    { fqn: "client", kind: "actor", title: "クライアント" },
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.conn", kind: "container", title: "コネクションハンドラー", color: "m_conn" },
    { fqn: "server.conn.s", kind: "component", title: "セッション", color: "m_conn" },
    { fqn: "server.dispatcher", kind: "container", title: "コマンドディスパッチャ", color: "m_dispatcher" },
  ],
  relations: [
    {
      id: "client <-> server.conn",
      source: "client",
      target: "server.conn",
      title: "メッセージ",
      bidirectional: true,
      color: "red",
      tag: "overview",
    },
    { id: "server.conn -> server.dispatcher", source: "server.conn", target: "server.dispatcher", tag: "overview" },
    { id: "server.conn.s -> server.dispatcher", source: "server.conn.s", target: "server.dispatcher", tag: "v_conn" },
  ],
  views: [
    {
      id: "index",
      title: "全体像",
      direction: "TB",
      tag: "overview",
      include: [{ fqn: "client" }, { fqn: "server" }, { fqn: "server.conn" }, { fqn: "server.dispatcher" }],
    },
    {
      id: "conn",
      of: "server.conn",
      title: "コネクションハンドラー",
      direction: "TB",
      tag: "v_conn",
      include: [{ fqn: "server.conn" }, { fqn: "server.conn.s" }, { fqn: "server.dispatcher" }],
    },
  ],
};

describe("withJourneys", () => {
  it("adds the listed relations of the overview to the module's view without their color, and includes their ends missing from the view", () => {
    // GIVEN: input(Record<string, string[]>)
    const journeys: Record<string, string[]> = { conn: ["client <-> server.conn"] };

    // WHEN
    const result = withJourneys(model, journeys);

    // THEN
    expect(result.relations.filter((relation) => relation.tag === "v_conn")).toEqual([
      { id: "server.conn.s -> server.dispatcher", source: "server.conn.s", target: "server.dispatcher", tag: "v_conn" },
      {
        id: "client <-> server.conn",
        source: "client",
        target: "server.conn",
        title: "メッセージ",
        bidirectional: true,
        tag: "v_conn",
      },
    ]);
    expect(result.views[1]?.include.map((entry) => entry.fqn)).toContain("client");
  });

  it("draws the elements outside the module faded, in their color (or the neutral color) mixed with white, and leaves the module and its parts as they are", () => {
    // GIVEN: input(Record<string, string[]>)
    const journeys: Record<string, string[]> = { conn: ["client <-> server.conn"] };

    // GIVEN: output(C4View["include"])
    const expected: C4View["include"] = [
      { fqn: "server.conn" },
      { fqn: "server.conn.s" },
      { fqn: "server.dispatcher", faded: "m_dispatcher_faded" },
      { fqn: "client", faded: "faded" },
    ];

    // WHEN
    const result = withJourneys(model, journeys);

    // THEN
    expect(result.views[1]?.include).toEqual(expected);
    expect(result.colors).toEqual({
      m_conn: "#2f6bd8",
      m_dispatcher: "#7a4cd9",
      m_dispatcher_faded: "#e4dbf7",
      faded: "#e0e3e8",
    });
  });

  it("draws the elements outside the module faded in the module's further diagrams too, without adding the relations of the overview to them", () => {
    // GIVEN: input(C4Model)
    const withMore: C4Model = {
      ...model,
      views: [
        ...model.views,
        {
          id: "conn_2",
          page: "conn",
          title: "認証",
          direction: "TB",
          tag: "v_conn_2",
          include: [{ fqn: "server.conn" }, { fqn: "server.conn.s" }, { fqn: "server.dispatcher" }],
        },
      ],
    };

    // GIVEN: input(Record<string, string[]>)
    const journeys: Record<string, string[]> = { conn: ["client <-> server.conn"] };

    // GIVEN: output(C4View["include"])
    const expected: C4View["include"] = [
      { fqn: "server.conn" },
      { fqn: "server.conn.s" },
      { fqn: "server.dispatcher", faded: "m_dispatcher_faded" },
    ];

    // WHEN
    const result = withJourneys(withMore, journeys);

    // THEN
    expect(result.views[2]?.include).toEqual(expected);
    expect(result.relations.filter((relation) => relation.tag === "v_conn_2")).toEqual([]);
  });

  it("leaves the views of pages without a journey as they are", () => {
    // WHEN
    const result = withJourneys(model, {});

    // THEN
    expect(result).toEqual(model);
  });

  it("throws, listing all of them, for relations not in the overview, pages that are not a module's, and IDs the page already has", () => {
    // GIVEN: input(Record<string, string[]>)
    const journeys: Record<string, string[]> = {
      conn: ["client -> server.conn", "server.conn.s -> server.dispatcher"],
      index: ["server.conn -> server.dispatcher"],
    };
    const withSameId: C4Model = {
      ...model,
      relations: [
        ...model.relations,
        {
          id: "server.conn.s -> server.dispatcher",
          source: "server.conn.s",
          target: "server.dispatcher",
          tag: "overview",
        },
      ],
    };

    // WHEN
    // THEN
    expect(() => withJourneys(withSameId, journeys)).toThrow(
      [
        "the journeys do not match the overview:",
        "index journey: the page is not a module's",
        "conn journey: client -> server.conn is not a relation of the overview",
        "conn journey: the page already has a relation server.conn.s -> server.dispatcher",
      ].join("\n"),
    );
  });
});
