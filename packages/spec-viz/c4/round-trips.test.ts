import { describe, expect, it } from "vite-plus/test";
import { mergeRoundTrips } from "./round-trips.ts";
import type { C4Relation } from "./types.ts";

const relation = (source: string, target: string, title?: string): C4Relation => ({
  id: `${source} -> ${target}`,
  source,
  target,
  ...(title ? { title } : {}),
  tag: "overview",
});

describe("mergeRoundTrips", () => {
  it("joins the two relations of a round trip into one pointing away from the client, naming it with the way there, then the way back", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("server.conn", "client", "応答"),
      relation("client", "server.conn", "要求"),
      relation("server.conn", "server.engine", "読む"),
    ];

    // GIVEN: output(C4Relation[])
    const expected: C4Relation[] = [
      {
        id: "client <-> server.conn",
        source: "client",
        target: "server.conn",
        title: "要求 / 応答",
        tag: "overview",
        bidirectional: true,
      },
      relation("server.conn", "server.engine", "読む"),
    ];

    // WHEN
    const result = mergeRoundTrips(relations, ["client"]);

    // THEN
    expect(result).toEqual(expected);
  });

  it("joins a round trip with an element inside an element into one relation between the outer elements", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("client", "server.d"),
      relation("server.d", "server.s.p", "ステートメント"),
      relation("server.s", "server.d", "実行結果"),
    ];

    // GIVEN: output(C4Relation)
    const expected: C4Relation = {
      id: "server.d <-> server.s",
      source: "server.d",
      target: "server.s",
      title: "ステートメント / 実行結果",
      tag: "overview",
      bidirectional: true,
    };

    // WHEN
    const result = mergeRoundTrips(relations, ["client"]);

    // THEN
    expect(result).toEqual([relation("client", "server.d"), expected]);
  });

  it("gives one name when the way there and the way back have the same name", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("client", "server.a", "メッセージ"),
      relation("server.a", "client", "メッセージ"),
    ];

    // WHEN
    const result = mergeRoundTrips(relations, ["client"]);

    // THEN
    expect(result.map((merged) => merged.title)).toEqual(["メッセージ"]);
  });

  it("names the relation leaving out the side without a name", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [relation("client", "server.a"), relation("server.a", "client", "応答")];

    // WHEN
    const result = mergeRoundTrips(relations, ["client"]);

    // THEN
    expect(result.map((merged) => merged.title)).toEqual(["応答"]);
  });

  it("returns relations that are not round trips as they are", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("client", "server.a"),
      relation("server.a", "server.b"),
      relation("server.b", "server.c"),
    ];

    // WHEN
    const result = mergeRoundTrips(relations, ["client"]);

    // THEN
    expect(result).toEqual(relations);
  });

  it("throws when there are two or more relations back", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("client", "server.s"),
      relation("server.s.a", "client"),
      relation("server.s.b", "client"),
    ];

    // WHEN
    // THEN
    expect(() => mergeRoundTrips(relations, ["client"])).toThrow("client -> server.s has more than one relation back");
  });

  it("throws for a round trip whose ends are the same number of steps from the client, as its direction cannot be decided", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [relation("server.a", "server.b"), relation("server.b", "server.a")];

    // WHEN
    // THEN
    expect(() => mergeRoundTrips(relations, ["client"])).toThrow(
      "cannot tell which of server.a -> server.b and server.b -> server.a goes out from the client",
    );
  });
});
