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
  it("picks the relation that closes a cycle toward the element nearer the client, and no other relation of the cycle", () => {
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

  it("does not pick a relation that closes no cycle, even when it goes toward the element nearer the client", () => {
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
