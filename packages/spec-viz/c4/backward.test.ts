import { describe, expect, it } from "vite-plus/test";
import { backwardRelations } from "./backward.ts";
import type { C4Relation } from "./types.ts";

const relation = (source: string, target: string): C4Relation => ({
  id: `${source} -> ${target}`,
  source,
  target,
  tag: "overview",
});

describe("backwardRelations", () => {
  it("輪を作り、クライアントに近い要素へ向かう関係を選び、輪のほかの関係は選ばない", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("client", "server.conn"),
      relation("server.conn", "server.session.parser"),
      relation("server.session.parser", "server.session.prepare"),
      relation("server.session.prepare", "server.conn"),
    ];

    // WHEN
    const result = backwardRelations(relations, ["client"]);

    // THEN
    expect([...result]).toEqual(["server.session.prepare -> server.conn"]);
  });

  it("クライアントに近い要素へ向かっても、輪を作らない関係は選ばない", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      relation("client", "server.prepare"),
      relation("server.prepare", "server.engine"),
      relation("server.prepare", "server.optimizer"),
      relation("server.optimizer", "server.executor"),
      relation("server.executor", "server.engine"),
    ];

    // WHEN
    const result = backwardRelations(relations, ["client"]);

    // THEN
    expect(result.size).toBe(0);
  });
});
