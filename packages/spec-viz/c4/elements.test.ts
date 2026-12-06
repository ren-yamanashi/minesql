import { describe, expect, it } from "vite-plus/test";
import { ElementRegistry, nested, parentOf } from "./elements.ts";

describe("parentOf", () => {
  it("drops the last id", () => {
    expect(parentOf("server.conn.s")).toBe("server.conn");
    expect(parentOf("client")).toBeUndefined();
  });
});

describe("nested", () => {
  it("is true when one element is inside the other, in either order", () => {
    expect(nested("server.session", "server.session.parser")).toBe(true);
    expect(nested("server.session.parser", "server.session")).toBe(true);
  });

  it("is false for siblings whose ids share a prefix", () => {
    expect(nested("server.dict", "server.dictionary")).toBe(false);
  });
});

describe("ElementRegistry", () => {
  it("returns the element already under the parent with a name that compares equal", () => {
    const registry = new ElementRegistry();
    const first = registry.ensure("server.dict", "DC", { kind: "component", title: "ディクショナリクライアント" });
    const again = registry.ensure("server.dict", "C", {
      kind: "component",
      title: "ディクショナリクライアント (データディクショナリの構成要素)",
    });
    expect(again).toBe(first);
    expect(first.fqn).toBe("server.dict.dc");
    expect(registry.elements).toHaveLength(1);
  });

  it("keeps elements of the same name under different parents apart", () => {
    const registry = new ElementRegistry();
    const a = registry.ensure("server.optimizer", "PL", { kind: "component", title: "実行計画" });
    const b = registry.ensure("server.executor", "PL", { kind: "component", title: "実行計画" });
    expect([a.fqn, b.fqn]).toEqual(["server.optimizer.pl", "server.executor.pl"]);
  });

  it("numbers an id that is taken under the parent by another name", () => {
    const registry = new ElementRegistry();
    registry.ensure(undefined, "ext_x", { kind: "external", title: "A" });
    expect(registry.ensure(undefined, "ext_x", { kind: "external", title: "B" }).fqn).toBe("ext_x2");
  });

  it("makes LikeC4 identifiers of mermaid ids", () => {
    const registry = new ElementRegistry();
    expect(registry.ensure(undefined, "1-a", { kind: "external", title: "A" }).fqn).toBe("n1_a");
  });
});
