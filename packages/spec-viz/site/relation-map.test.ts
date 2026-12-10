import { describe, expect, it } from "vite-plus/test";
import { overviewTag } from "../c4/overview.ts";
import type { C4Model, C4Relation } from "../c4/types.ts";
import { mapViewId, withRelationMap } from "./relation-map.ts";

const relation = (id: string, source: string, target: string, tag = overviewTag): C4Relation => ({
  id,
  source,
  target,
  tag,
});
const model: C4Model = {
  colors: { conn: "#2f6f9f", dispatcher: "#8a5a2b" },
  elements: [
    { fqn: "client", kind: "actor", title: "クライアント" },
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.conn", kind: "container", title: "コネクションハンドラー", color: "conn" },
    { fqn: "server.dispatcher", kind: "container", title: "ディスパッチャー", color: "dispatcher" },
    { fqn: "server.session", kind: "container", title: "セッション" },
  ],
  relations: [
    relation("client <-> server.conn", "client", "server.conn"),
    relation("server.conn -> server.dispatcher", "server.conn", "server.dispatcher"),
    relation("server.dispatcher -> server.session", "server.dispatcher", "server.session"),
    relation("conn: client -> server.conn", "client", "server.conn", "connection"),
  ],
  views: [{ id: "index", title: "Overview", direction: "TB", tag: overviewTag, include: [] }],
};

describe("mapViewId", () => {
  it("names the view of the relation's map after its slug", () => {
    // WHEN
    const result = mapViewId("protocol");

    // THEN
    expect(result).toBe("protocol_map");
  });
});

describe("withRelationMap", () => {
  it("adds the view of the ends and the faded rest under their parents, with copies of the overview's relations among them", () => {
    // WHEN
    const result = withRelationMap(model, "protocol", ["client", "server.conn"], {
      element: "server.dispatcher",
      title: "その先",
    });

    // THEN
    expect(result.views.at(-1)).toEqual({
      id: "protocol_map",
      title: "protocol",
      direction: "TB",
      tag: "protocol_map",
      include: [
        { fqn: "server" },
        { fqn: "client" },
        { fqn: "server.conn" },
        { fqn: "server.dispatcher", title: "その先", faded: "dispatcher_faded" },
      ],
    });
    expect(result.relations.slice(model.relations.length)).toEqual([
      relation("client <-> server.conn", "client", "server.conn", "protocol_map"),
      relation("server.conn -> server.dispatcher", "server.conn", "server.dispatcher", "protocol_map"),
    ]);
    expect(Object.keys(result.colors)).toEqual(["conn", "dispatcher", "dispatcher_faded"]);
    expect(Object.keys(model.colors)).toEqual(["conn", "dispatcher"]);
  });

  it.each<[string, string, string[]]>([
    [
      "the overview lacks the rest",
      "server.optimizer",
      [
        "relations/protocol journey rest: server.optimizer is not an element of the overview",
        "relations/protocol journey rest: the overview has no relation between server.optimizer and client or server.conn",
      ],
    ],
    [
      "the overview has no relation between the rest and an end",
      "server.session",
      [
        "relations/protocol journey rest: the overview has no relation between server.session and client or server.conn",
      ],
    ],
  ])("throws, listing every mismatch, when %s", (_, rest, mismatches) => {
    // WHEN
    const make = () =>
      withRelationMap(model, "protocol", ["client", "server.conn"], { element: rest, title: "その先" });

    // THEN
    expect(make).toThrow(`the texts do not match the specification:\n${mismatches.join("\n")}`);
  });
});
