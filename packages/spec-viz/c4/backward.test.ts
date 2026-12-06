import { describe, expect, it } from "vite-plus/test";
import { backwardRelations, withReturnsToEntry } from "./backward.ts";
import type { C4Model, C4Relation } from "./types.ts";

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

describe("withReturnsToEntry", () => {
  const inView = (source: string, target: string): C4Relation => ({ ...relation(source, target), tag: "v_session" });
  const model = (relations: C4Relation[]): C4Model => ({
    colors: {},
    elements: [],
    relations,
    views: [{ id: "session", title: "内部セッション", direction: "TB", tag: "v_session", include: [] }],
  });

  it("lays out backward a relation into a part of the view's entry from an element the entry does not relate to", () => {
    // GIVEN: input(C4Model)
    const input = model([
      inView("server.dispatcher", "server.session.s"),
      inView("server.session.s", "server.session.c"),
      inView("server.session.c", "server.dispatcher.g"),
      inView("server.session.s", "server.dispatcher.g"),
    ]);

    // WHEN
    const result = withReturnsToEntry(input);

    // THEN
    expect(result.relations.map((relation) => relation.laidOutBackward)).toEqual([
      undefined,
      undefined,
      true,
      undefined,
    ]);
  });

  it("changes nothing in the overview or in a view without one entry", () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model([inView("a", "b"), inView("c", "b"), inView("b", "a.x")]),
      relations: [inView("a", "b"), inView("c", "b"), inView("b", "a.x"), relation("client", "server.conn.x")],
    };

    // WHEN
    const result = withReturnsToEntry(input);

    // THEN
    expect(result.relations.some((relation) => relation.laidOutBackward)).toBe(false);
  });
});
