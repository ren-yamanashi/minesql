import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "./texts.ts";
import { parseTexts, printTexts } from "./texts-yaml.ts";

describe("printTexts", () => {
  it("writes YAML that reads back to the same texts", () => {
    // GIVEN: input(PageTexts)
    const texts: PageTexts = {
      elements: { "server.session": "実行する。\nまた、`状態` を保持する", client: "" },
      relations: { "client -> server.conn": "メッセージ (X Protocol)", "server.s -> server.c (2)": "NO: 失敗" },
    };

    // WHEN
    const result = parseTexts(printTexts(texts), "test.yaml");

    // THEN
    expect(result).toEqual(texts);
  });
});

describe("parseTexts", () => {
  it("reads the texts of a table as its name, the meanings of its fields and the tables they open", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "layouts:",
      "  a.md#1:",
      "    title: ページの配置",
      "    fields:",
      "      ヘッダー: 共通のヘッダー",
      "      本体:",
      "    opens:",
      "      ヘッダー: b.md#1",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      layouts: {
        "a.md#1": {
          title: "ページの配置",
          fields: { ヘッダー: "共通のヘッダー", 本体: "" },
          opens: { ヘッダー: "b.md#1" },
        },
      },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("reads the tables not drawn as a mapping from table IDs to reasons", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "undrawn:", "  a.md#2: 列が違うため"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = { elements: {}, relations: {}, undrawn: { "a.md#2": "列が違うため" } };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("reads the titles of the flowcharts as a mapping from diagram IDs to titles, and a title without a value as empty", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "flows:",
      "  a.md#検索: 検索",
      '  a.md#処理の流れ: ""',
      "  b.md#処理の流れ:",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      flows: { "a.md#検索": "検索", "a.md#処理の流れ": "", "b.md#処理の流れ": "" },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("throws when flows is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("flows: x", "test.yaml")).toThrow("test.yaml flows: not a mapping");
  });

  it("reads the titles of the sequence diagrams as a mapping from diagram IDs to titles", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "sequences:",
      "  a.md#コミット: コミット",
      "  a.md#処理の流れ:",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      sequences: { "a.md#コミット": "コミット", "a.md#処理の流れ": "" },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("throws when sequences is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("sequences: x", "test.yaml")).toThrow("test.yaml sequences: not a mapping");
  });

  it("reads the tables the messages of each sequence diagram open, keyed by the diagram and by the message", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "opens:",
      "  a.md#処理の流れ:",
      "    AuthenticateContinue: b.md#資格情報",
    ].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result.opens).toEqual({ "a.md#処理の流れ": { AuthenticateContinue: "b.md#資格情報" } });
  });

  it("throws when opens or the messages of a diagram are not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("opens: x", "test.yaml")).toThrow("test.yaml opens: not a mapping");
    expect(() => parseTexts("opens:\n  a.md#流れ: x", "test.yaml")).toThrow("test.yaml opens a.md#流れ: not a mapping");
  });

  it("reads how each tree of models/ is drawn, by its file", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "trees:", "  m/t.md:", "    title: 式の解決"].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({ elements: {}, relations: {}, trees: { "m/t.md": { title: "式の解決" } } });
  });

  it("reads what the page adds to its diagram of the parts, the lines its views lift, and the boxes that open it", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "additions:",
      "  elements:",
      "    CH:",
      "      name: コネクションハンドラー",
      "      from: a.md#開始",
      "  relations:",
      "    - { source: CH, target: S, label: 開く, from: a.md#開始 }",
      "lifts:",
      "  storage:",
      "    - server.prepare",
      "    - server.session: ext_s2",
      "openedBy:",
      "  session: ext_cmd",
    ].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({
      elements: {},
      relations: {},
      additions: {
        elements: { CH: { name: "コネクションハンドラー", from: "a.md#開始" } },
        relations: [{ source: "CH", target: "S", label: "開く", from: "a.md#開始" }],
      },
      lifts: { storage: { "server.prepare": "server.prepare", "server.session": "ext_s2" } },
      openedBy: { session: "ext_cmd" },
    });
  });

  it("reads the boxes that open the page as one element or a list of elements of each view", () => {
    // GIVEN: input(string)
    const yaml: string = ["openedBy:", "  session: ext_cmd", "  storage_3: [ext_d, ext_a2]"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      openedBy: { session: "ext_cmd", storage_3: ["ext_d", "ext_a2"] },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
  });

  it("throws when openedBy is not a mapping, or the boxes of a view are neither a string nor a list of strings that is not empty", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("openedBy: x", "test.yaml")).toThrow("test.yaml openedBy: not a mapping");
    expect(() => parseTexts("openedBy:\n  s: { a: b }", "test.yaml")).toThrow("test.yaml openedBy s: not a string");
    expect(() => parseTexts("openedBy:\n  s: [a, 1]", "test.yaml")).toThrow("test.yaml openedBy s 1: not a string");
    expect(() => parseTexts("openedBy:\n  s: []", "test.yaml")).toThrow("test.yaml openedBy s: an empty list");
  });

  it("reads the elements the module's diagrams draw faded though the model puts them in the module, by their fqns", () => {
    // GIVEN: input(string)
    const yaml: string = ["outside:", "  - server.session.c"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = { elements: {}, relations: {}, outside: ["server.session.c"] };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
    expect(() => parseTexts("outside: server.session.c", "test.yaml")).toThrow("test.yaml outside: not a list");
  });

  it("reads the boxes of the flowcharts of the specification drawn faded, keyed by the flowchart and the box", () => {
    // GIVEN: input(string)
    const yaml: string = ["flowOutside:", "  a.md#処理の流れ:", "    PR: prepare", "    C: external"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      flowOutside: { "a.md#処理の流れ": { PR: "prepare", C: "external" } },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
    expect(() => parseTexts("flowOutside: [a]", "test.yaml")).toThrow("test.yaml flowOutside: not a mapping");
  });

  it("reads the names the participants of the sequence diagrams are drawn by, keyed by the diagram and the name it shows", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "participants:",
      "  a.md#コミット:",
      "    一覧: トランザクション",
      "    行ロック: ロック",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      participants: { "a.md#コミット": { 一覧: "トランザクション", 行ロック: "ロック" } },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
    expect(() => parseTexts("participants: [a]", "test.yaml")).toThrow("test.yaml participants: not a mapping");
    expect(() => parseTexts("participants:\n  a.md#コミット: x", "test.yaml")).toThrow(
      "test.yaml participants a.md#コミット: not a mapping",
    );
  });

  it("reads the titles of the models of scenarios as a mapping from their files to titles", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "scenarios:", "  m/s.md: 入れ子"].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({ elements: {}, relations: {}, scenarios: { "m/s.md": "入れ子" } });
  });

  it("throws when scenarios is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("scenarios: x", "test.yaml")).toThrow("test.yaml scenarios: not a mapping");
  });

  it("reads the titles of the models of ranges as a mapping from their files to titles", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "ranges:", "  m/r.md: 条件が作る区間"].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({ elements: {}, relations: {}, ranges: { "m/r.md": "条件が作る区間" } });
  });

  it("reads the titles of the models of timelines as a mapping from their files to titles", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "timelines:", "  p/t.md: 対応付け"].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({ elements: {}, relations: {}, timelines: { "p/t.md": "対応付け" } });
  });

  it("reads the ids of the tables shown as written by their title, and the sections shown as written", () => {
    // GIVEN: input(string)
    const yaml: string = ["tables:", "  エラーの表: [e/e.md#接続, e/e.md#認証]", "prose: [i.md#目的]"].join("\n");

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({
      elements: {},
      relations: {},
      tables: { エラーの表: ["e/e.md#接続", "e/e.md#認証"] },
      prose: ["i.md#目的"],
    });
  });

  it("throws when the tables of a title or prose is not a list", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("tables:\n  表: e/e.md#接続", "test.yaml")).toThrow("test.yaml tables 表: not a list");
    expect(() => parseTexts("prose: i.md#目的", "test.yaml")).toThrow("test.yaml prose: not a list");
  });

  it("reads the titles of the models of grammar rules as a mapping from their files to titles", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "syntax:", "  parser/entry.md: ステートメントの入口"].join(
      "\n",
    );

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual({ elements: {}, relations: {}, syntax: { "parser/entry.md": "ステートメントの入口" } });
  });

  it("reads how each state diagram is drawn, and each further view's own texts, by their ids", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "states:",
      "  a.md#状態遷移:",
      "    title: 接続の状態",
      "    path: [invalid, accepted]",
      "    sink: closing",
      "    noteFrom: accepted",
      "    sideStates: セッションの状態",
      "    events: 状態を動かす出来事",
      "    eventsInBand: [どの経路も]",
      "views:",
      "  connection_2:",
      "    title: 認証の構成要素",
      "    titles:",
      '      server.conn.v: "アカウント\\n照合ハンドラ"',
      "    elements:",
      "      server.session: 実行ユーザーを持つ",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      states: {
        "a.md#状態遷移": {
          title: "接続の状態",
          path: ["invalid", "accepted"],
          sink: "closing",
          noteFrom: "accepted",
          sideStates: "セッションの状態",
          events: "状態を動かす出来事",
          eventsInBand: ["どの経路も"],
        },
      },
      views: {
        connection_2: {
          title: "認証の構成要素",
          titles: { "server.conn.v": "アカウント\n照合ハンドラ" },
          elements: { "server.session": "実行ユーザーを持つ" },
        },
      },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("throws when states is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("states: x", "test.yaml")).toThrow("test.yaml states: not a mapping");
  });

  it("throws when a table's name is not a string", () => {
    // GIVEN: input(string)
    const yaml: string = ["layouts:", "  a.md#1:", "    fields: {}"].join("\n");

    // WHEN
    // THEN
    expect(() => parseTexts(yaml, "test.yaml")).toThrow("test.yaml layouts: the title of a.md#1 is not a string");
  });

  it("throws when layouts is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("layouts: x", "test.yaml")).toThrow("test.yaml layouts: not a mapping");
  });

  it("throws when the texts of a table are not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("layouts:\n  a.md#1: x", "test.yaml")).toThrow(
      "test.yaml layouts: a.md#1 is not a mapping",
    );
  });

  it("reads a key without a value as an empty text", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements:", "  server:", "relations:", "  a -> b: 読む"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = { elements: { server: "" }, relations: { "a -> b": "読む" } };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("throws when a text is not a string", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements:", "  server:", "    - a"].join("\n");

    // WHEN
    // THEN
    expect(() => parseTexts(yaml, "test.yaml")).toThrow("test.yaml elements: the text of server is not a string");
  });

  it("throws when there is a key other than the keys of the page's texts", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("edges: {}", "test.yaml")).toThrow("test.yaml: unknown keys edges");
  });

  it("reads the purpose, the names on the page, the relations added from the overview and the main flow", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "purpose: 旅の入口",
      "elements: {}",
      "relations: {}",
      "titles:",
      "  server.conn.s: サーバー (X Plugin)",
      "journey:",
      "  - client <-> server.conn",
      "mainFlow:",
      "  id: a.md#処理の流れ",
      "  heading: 主な流れ",
      "  restHeading: 細部",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      purpose: "旅の入口",
      elements: {},
      relations: {},
      titles: { "server.conn.s": "サーバー (X Plugin)" },
      journey: ["client <-> server.conn"],
      mainFlow: { id: "a.md#処理の流れ", heading: "主な流れ", restHeading: "細部" },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
  });

  it("reads a main flow of several diagrams and the drawings of other pages the page draws", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "mainFlow:",
      "  id:",
      "    - a.md#処理の流れ",
      "    - b.md#処理の流れ",
      "  heading: 主な流れ",
      "  restHeading: 細部",
      "drawings:",
      "  - m/c.md",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      mainFlow: { id: ["a.md#処理の流れ", "b.md#処理の流れ"], heading: "主な流れ", restHeading: "細部" },
      drawings: ["m/c.md"],
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
  });

  it("reads the drawings each section places in the order it draws them, keyed by the section", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "order:",
      "  a.md#挿入:",
      "    - a.md#挿入",
      "    - m/c.md",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = { elements: {}, relations: {}, order: { "a.md#挿入": ["a.md#挿入", "m/c.md"] } };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
  });

  it("throws when order is not a mapping or the drawings of a section are not a list", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("order: a", "test.yaml")).toThrow("test.yaml order: not a mapping");
    expect(() => parseTexts("order:\n  a.md#挿入: b", "test.yaml")).toThrow("test.yaml order a.md#挿入: not a list");
  });

  it("reads where the links after each drawing lead, keyed by the drawing", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "leadsTo:",
      "  m/s.md:",
      "    - a.md#認証",
      "    - /connection/auth-handler",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      leadsTo: { "m/s.md": ["a.md#認証", "/connection/auth-handler"] },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
    expect(parseTexts(printTexts(expected), "test.yaml")).toEqual(expected);
  });

  it("throws when leadsTo is not a mapping or the destinations after a drawing are not a list", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("leadsTo: a", "test.yaml")).toThrow("test.yaml leadsTo: not a mapping");
    expect(() => parseTexts("leadsTo:\n  m/s.md: /a", "test.yaml")).toThrow("test.yaml leadsTo m/s.md: not a list");
  });

  it("throws when the purpose is not a string, journey is not a list, mainFlow lacks a heading or has an unknown key", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("purpose: [a]", "test.yaml")).toThrow("test.yaml purpose: not a string");
    expect(() => parseTexts("journey: a", "test.yaml")).toThrow("test.yaml journey: not a list");
    expect(() => parseTexts("mainFlow:\n  id: a\n  heading: b", "test.yaml")).toThrow(
      "test.yaml mainFlow restHeading: not a string",
    );
    expect(() => parseTexts("mainFlow:\n  id: a\n  title: b", "test.yaml")).toThrow(
      "test.yaml mainFlow: unknown keys title",
    );
    expect(() => parseTexts("mainFlow:\n  id: []\n  heading: a\n  restHeading: b", "test.yaml")).toThrow(
      "test.yaml mainFlow id: an empty list",
    );
    expect(() => parseTexts("drawings: a", "test.yaml")).toThrow("test.yaml drawings: not a list");
  });

  it("throws when the whole is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("- a", "test.yaml")).toThrow("test.yaml: not a mapping");
  });
});
