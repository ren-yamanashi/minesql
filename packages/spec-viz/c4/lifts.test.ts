import { describe, expect, it } from "vite-plus/test";
import { fadedHex, neutralColor } from "./colors.ts";
import { withLifts } from "./lifts.ts";
import type { C4Model } from "./types.ts";

const model: C4Model = {
  colors: { m_session: "#0f8a7e" },
  elements: [
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.engine", kind: "container", title: "ストレージエンジン" },
    { fqn: "server.engine.bp", kind: "component", title: "バッファプール" },
    { fqn: "server.engine.bp.lru", kind: "component", title: "LRU" },
    { fqn: "server.engine.tx", kind: "component", title: "トランザクション" },
    { fqn: "server.prepare", kind: "container", title: "プリペア" },
    { fqn: "server.session", kind: "container", title: "内部セッション" },
    { fqn: "ext_s2", kind: "external", title: "内部セッション", color: "m_session" },
  ],
  relations: [
    {
      id: "server.engine.bp -> server.engine.tx",
      source: "server.engine.bp",
      target: "server.engine.tx",
      tag: "v_storage",
    },
    { id: "a", source: "server.prepare", target: "server.engine.bp.lru", title: "読む", tag: "v_bp" },
    { id: "b", source: "server.prepare", target: "server.engine.bp", title: "書く", tag: "v_bp" },
    { id: "c", source: "server.engine.bp", target: "server.prepare", title: "返す", tag: "v_bp" },
    { id: "d", source: "server.prepare", target: "server.engine.bp", title: "読む", tag: "v_bp" },
    { id: "e", source: "server.session", target: "server.engine.tx", title: "開始する", tag: "v_tx" },
  ],
  views: [
    {
      id: "storage",
      of: "server.engine",
      title: "ストレージエンジン",
      direction: "TB",
      tag: "v_storage",
      include: [{ fqn: "server.engine.bp" }],
    },
    {
      id: "storage_2",
      of: "server.engine.bp",
      page: "storage",
      title: "バッファプール",
      direction: "TB",
      tag: "v_bp",
      include: [{ fqn: "server.engine.bp" }, { fqn: "server.engine.bp.lru" }, { fqn: "server.prepare", size: "small" }],
    },
    {
      id: "storage_3",
      of: "server.engine.tx",
      page: "storage",
      title: "トランザクション",
      direction: "TB",
      tag: "v_tx",
      include: [{ fqn: "server.engine.tx", title: "トランザクション\nシステム" }, { fqn: "server.session" }],
    },
  ],
};

describe("withLifts", () => {
  it("draws the lines of the listed elements with the parts' insides as faded lines with the parts, one for each element, part and direction", () => {
    // GIVEN
    const lifts = { storage: { storage: { "server.prepare": "server.prepare", "server.session": "ext_s2" } } };

    // WHEN
    const result = withLifts(model, lifts);

    // THEN
    const lifted = result.relations.slice(model.relations.length);
    expect(lifted).toEqual([
      {
        id: "server.prepare -> server.engine.bp",
        source: "server.prepare",
        target: "server.engine.bp",
        title: "読む\n書く",
        tag: "v_storage",
      },
      {
        id: "server.engine.bp -> server.prepare",
        source: "server.engine.bp",
        target: "server.prepare",
        title: "返す",
        tag: "v_storage",
      },
      {
        id: "ext_s2 -> server.engine.tx",
        source: "ext_s2",
        target: "server.engine.tx",
        title: "開始する",
        tag: "v_storage",
      },
    ]);
    expect(result.views[0]?.include).toEqual([
      { fqn: "server.engine.bp" },
      { fqn: "server.engine.tx", title: "トランザクション\nシステム" },
      { fqn: "server.prepare", faded: "faded" },
      { fqn: "ext_s2", faded: "m_session_faded" },
    ]);
    expect(result.colors).toEqual({
      m_session: "#0f8a7e",
      faded: fadedHex(neutralColor),
      m_session_faded: fadedHex("#0f8a7e"),
    });
  });

  it("leaves the views no page's texts lift as they are", () => {
    // WHEN
    const result = withLifts(model, {});

    // THEN
    expect(result).toEqual(model);
  });

  it("throws, listing every mismatch: an element drawn in a listed one's place that is not an element, a listed element without a line with a part, and a view of another page", () => {
    // GIVEN
    const lifts = {
      storage: { storage: { "server.prepare": "ext_none", "server.engine": "server.engine" } },
      session: { storage_2: { "server.prepare": "server.prepare" } },
    };

    // WHEN
    const run = () => withLifts(model, lifts);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "storage lifts storage: ext_none, drawn in the place of server.prepare, is not an element",
        "storage lifts storage: server.engine has no line with a part in the diagrams of the parts' insides",
        "session lifts: storage_2 is not a view of the page",
      ].join("\n"),
    );
  });
});
