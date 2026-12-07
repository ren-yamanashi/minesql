import { describe, expect, it } from "vite-plus/test";
import { ElementRegistry, nested, parentOf } from "./elements.ts";
import type { C4Element } from "./types.ts";

describe("parentOf", () => {
  it("returns the FQN without the last ID", () => {
    // WHEN
    // THEN
    expect(parentOf("server.conn.s")).toBe("server.conn");
  });

  it("returns undefined for a top-level element", () => {
    // WHEN
    // THEN
    expect(parentOf("client")).toBeUndefined();
  });
});

describe("nested", () => {
  it("returns true when one is inside the other, in either order", () => {
    // WHEN
    // THEN
    expect(nested("server.session", "server.session.parser")).toBe(true);
    expect(nested("server.session.parser", "server.session")).toBe(true);
  });

  it("returns false for siblings whose IDs begin the same", () => {
    // WHEN
    // THEN
    expect(nested("server.dict", "server.dictionary")).toBe(false);
  });
});

describe("ElementRegistry", () => {
  describe("ensure", () => {
    it("returns the element under the same parent whose name compares equal", () => {
      const registry = new ElementRegistry();
      const first = registry.ensure("server.dict", "DC", { kind: "component", title: "ディクショナリクライアント" });

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = {
        kind: "component",
        title: "ディクショナリクライアント (データディクショナリの構成要素)",
      };

      // WHEN
      const result = registry.ensure("server.dict", "C", init);

      // THEN
      expect(result).toBe(first);
      expect(first.fqn).toBe("server.dict.dc");
      expect(registry.elements).toHaveLength(1);
    });

    it("keeps elements of the same name under different parents apart", () => {
      const registry = new ElementRegistry();
      const first = registry.ensure("server.optimizer", "PL", { kind: "component", title: "実行計画" });

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "component", title: "実行計画" };

      // WHEN
      const result = registry.ensure("server.executor", "PL", init);

      // THEN
      expect([first.fqn, result.fqn]).toEqual(["server.optimizer.pl", "server.executor.pl"]);
    });

    it("numbers an ID that an element of another name under the same parent already uses", () => {
      const registry = new ElementRegistry();
      registry.ensure(undefined, "ext_x", { kind: "external", title: "A" });

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "external", title: "B" };

      // WHEN
      const result = registry.ensure(undefined, "ext_x", init);

      // THEN
      expect(result.fqn).toBe("ext_x2");
    });

    it("makes a LikeC4 identifier from a mermaid ID", () => {
      const registry = new ElementRegistry();

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "external", title: "A" };

      // WHEN
      const result = registry.ensure(undefined, "1-a", init);

      // THEN
      expect(result.fqn).toBe("n1_a");
    });

    it("tells elements apart by the name given in place of the title compared without its note", () => {
      const registry = new ElementRegistry();
      const first = registry.ensure(undefined, "server", { kind: "system", title: "サーバー" });

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "external", title: "サーバー (DDL の SQL コマンド)" };

      // WHEN
      const result = registry.ensure(undefined, "ext_v", init, init.title);

      // THEN
      expect(result).not.toBe(first);
      expect(result.fqn).toBe("ext_v");
    });
  });
});
