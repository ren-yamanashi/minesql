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
  it("往復の 2 本を、クライアントから遠ざかる向きの 1 本にまとめ、名前を行きと戻りの順に並べる", () => {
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

  it("要素の中の要素との往復を、外側の要素どうしの 1 本にまとめる", () => {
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

  it("行きと戻りの名前が同じなら、名前を 1 つだけ付ける", () => {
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

  it("名前のない片方を除いて名前を付ける", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [relation("client", "server.a"), relation("server.a", "client", "応答")];

    // WHEN
    const result = mergeRoundTrips(relations, ["client"]);

    // THEN
    expect(result.map((merged) => merged.title)).toEqual(["応答"]);
  });

  it("往復でない関係はそのまま返す", () => {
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

  it("戻りの関係が 2 本以上あれば例外を投げる", () => {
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

  it("クライアントから同じ数でたどれる往復は、向きを決められず例外を投げる", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [relation("server.a", "server.b"), relation("server.b", "server.a")];

    // WHEN
    // THEN
    expect(() => mergeRoundTrips(relations, ["client"])).toThrow(
      "cannot tell which of server.a -> server.b and server.b -> server.a goes out from the client",
    );
  });
});
