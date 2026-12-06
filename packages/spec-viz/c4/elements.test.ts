import { describe, expect, it } from "vite-plus/test";
import { ElementRegistry, nested, parentOf } from "./elements.ts";
import type { C4Element } from "./types.ts";

describe("parentOf", () => {
  it("最後の ID を除いた FQN を返す", () => {
    // WHEN
    // THEN
    expect(parentOf("server.conn.s")).toBe("server.conn");
  });

  it("最上位の要素では undefined を返す", () => {
    // WHEN
    // THEN
    expect(parentOf("client")).toBeUndefined();
  });
});

describe("nested", () => {
  it("一方が他方の中にあれば、順によらず true を返す", () => {
    // WHEN
    // THEN
    expect(nested("server.session", "server.session.parser")).toBe(true);
    expect(nested("server.session.parser", "server.session")).toBe(true);
  });

  it("ID の先頭が同じ兄弟の要素では false を返す", () => {
    // WHEN
    // THEN
    expect(nested("server.dict", "server.dictionary")).toBe(false);
  });
});

describe("ElementRegistry", () => {
  describe("ensure", () => {
    it("同じ親の下に比べて同じ名前の要素があれば、その要素を返す", () => {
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

    it("親の違う同じ名前の要素を別の要素にする", () => {
      const registry = new ElementRegistry();
      const first = registry.ensure("server.optimizer", "PL", { kind: "component", title: "実行計画" });

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "component", title: "実行計画" };

      // WHEN
      const result = registry.ensure("server.executor", "PL", init);

      // THEN
      expect([first.fqn, result.fqn]).toEqual(["server.optimizer.pl", "server.executor.pl"]);
    });

    it("同じ親の下で別の名前の要素が使っている ID に番号を付ける", () => {
      const registry = new ElementRegistry();
      registry.ensure(undefined, "ext_x", { kind: "external", title: "A" });

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "external", title: "B" };

      // WHEN
      const result = registry.ensure(undefined, "ext_x", init);

      // THEN
      expect(result.fqn).toBe("ext_x2");
    });

    it("mermaid の ID から LikeC4 の識別子を作る", () => {
      const registry = new ElementRegistry();

      // GIVEN: input(Omit<C4Element, "fqn">)
      const init: Omit<C4Element, "fqn"> = { kind: "external", title: "A" };

      // WHEN
      const result = registry.ensure(undefined, "1-a", init);

      // THEN
      expect(result.fqn).toBe("n1_a");
    });
  });
});
