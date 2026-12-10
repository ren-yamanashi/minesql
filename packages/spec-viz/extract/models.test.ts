import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { classNames, parseModel, readModels } from "./models.ts";

const model = (body: string) => ["---", "from:", "  - m/a.md#流れ", "---", "", body].join("\n");
const fence = (source: string) => ["```mermaid", source, "```"].join("\n");

describe("parseModel", () => {
  it("reads the sections of the front matter and the one mermaid block, and its kind", () => {
    // WHEN
    const result = parseModel(model(fence("sequenceDiagram\n    A->>B: x")), "conn/x.md");

    // THEN
    expect(result).toEqual({
      id: "conn/x.md",
      module: "conn",
      from: ["m/a.md#流れ"],
      kind: "sequenceDiagram",
      source: "sequenceDiagram\n    A->>B: x",
    });
  });

  it("reads a yaml block as the kind its one key names", () => {
    // GIVEN
    const source = "links:\n  lines: []";

    // WHEN
    const result = parseModel(model(["```yaml", source, "```"].join("\n")), "dict/x.md");

    // THEN
    expect(result).toEqual({ id: "dict/x.md", module: "dict", from: ["m/a.md#流れ"], kind: "links", source });
  });

  it("throws for a yaml block whose keys name no kind of drawing", () => {
    // WHEN
    // THEN
    expect(() => parseModel(model(["```yaml", "tree: {}", "```"].join("\n")), "c/x.md")).toThrow(
      "models/c/x.md: not YAML with one key of links, band, ranges, timeline, joins",
    );
    expect(() => parseModel(model(["```yaml", "links: {}\nmore: 1", "```"].join("\n")), "c/x.md")).toThrow(
      "models/c/x.md: not YAML with one key of links, band, ranges, timeline, joins",
    );
  });

  it("reads a yaml block with the one key timeline as a timeline", () => {
    // GIVEN
    const source = "timeline:\n  participants: [C, S]";

    // WHEN
    const result = parseModel(model(["```yaml", source, "```"].join("\n")), "protocol/x.md");

    // THEN
    expect(result).toEqual({
      id: "protocol/x.md",
      module: "protocol",
      from: ["m/a.md#流れ"],
      kind: "timeline",
      source,
    });
  });

  it("reads a yaml block with the one key ranges as ranges", () => {
    // GIVEN
    const source = "ranges:\n  rows: []";

    // WHEN
    const result = parseModel(model(["```yaml", source, "```"].join("\n")), "opt/x.md");

    // THEN
    expect(result).toEqual({ id: "opt/x.md", module: "opt", from: ["m/a.md#流れ"], kind: "ranges", source });
  });

  it("reads a yaml block with the one key joins as joins", () => {
    // GIVEN
    const source = "joins:\n  from: a\n  to: b";

    // WHEN
    const result = parseModel(model(["```yaml", source, "```"].join("\n")), "s/j.md");

    // THEN
    expect(result).toEqual({ id: "s/j.md", module: "s", from: ["m/a.md#流れ"], kind: "joins", source });
  });

  it("reads at, the first words of the part a mermaid diagram is placed at", () => {
    // GIVEN
    const markdown = ["---", "from:", "  - m/a.md#流れ", "at: 作るときは", "---", "", fence("flowchart TD\n  a")];

    // WHEN
    const result = parseModel(markdown.join("\n"), "s/f.md");

    // THEN
    expect(result).toEqual({
      id: "s/f.md",
      module: "s",
      from: ["m/a.md#流れ"],
      kind: "flowchart",
      source: "flowchart TD\n  a",
      at: "作るときは",
    });
  });

  it.each([
    ["at that is not words", ["at: 1"], fence("flowchart TD\n  a"), "at is not words"],
    ["at of a class diagram", ["at: 作る"], fence("classDiagram\n  class A"), "at places a mermaid diagram"],
    ["at of a yaml block", ["at: 作る"], ["```yaml", "links: {}", "```"].join("\n"), "at places a mermaid diagram"],
    ["at of a tree", ["at: 作る", "drawing: tree"], fence("flowchart TD\n  a"), "at places a mermaid diagram"],
  ])("throws for %s", (_, lines, block, expected) => {
    // GIVEN: input(string)
    const markdown = ["---", "from:", "  - m/a.md#流れ", ...lines, "---", "", block].join("\n");

    // WHEN
    const result = () => parseModel(markdown, "s/f.md");

    // THEN
    expect(result).toThrow(expected);
  });

  it("reads one json block as scenarios, leaving its source to be read as such", () => {
    // WHEN
    const result = parseModel(model(["```json", '{ "draw": "stack" }', "```"].join("\n")), "conn/y.md");

    // THEN
    expect(result).toEqual({
      id: "conn/y.md",
      module: "conn",
      from: ["m/a.md#流れ"],
      kind: "scenario",
      source: '{ "draw": "stack" }',
    });
  });

  it("reads one ebnf block as grammar rules, leaving its source to be read as such", () => {
    // WHEN
    const result = parseModel(model(["```ebnf", "a ::= 'x'", "```"].join("\n")), "parser/a.md");

    // THEN
    expect(result).toEqual({
      id: "parser/a.md",
      module: "parser",
      from: ["m/a.md#流れ"],
      kind: "syntax",
      source: "a ::= 'x'",
    });
  });

  it("reads one yaml block of band as a model of bands", () => {
    // GIVEN
    const yaml = ["```yaml", "band:", "  unit: item", "  rows:", "    - cells: [{ name: a }]", "```"].join("\n");

    // WHEN
    const result = parseModel(model(yaml), "opt/x.md");

    // THEN
    expect(result).toMatchObject({ id: "opt/x.md", module: "opt", kind: "band", band: { unit: "item" } });
  });

  it("throws for a file without front matter, without one mermaid block, and of another kind of diagram", () => {
    // WHEN
    // THEN
    expect(() => parseModel(fence("flowchart LR\n  a --> b"), "c/x.md")).toThrow("models/c/x.md: no front matter");
    expect(() => parseModel(model(`説明\n\n${fence("flowchart LR\n  a --> b")}`), "c/x.md")).toThrow(
      "models/c/x.md: the text after the front matter is not one mermaid, yaml, json or ebnf block or one table",
    );
    expect(() => parseModel(model(fence("pie\n  'a': 1")), "c/x.md")).toThrow("models/c/x.md: not a class diagram");
    expect(() => parseModel(["---", "from: []", "---", "", fence("graph LR\n a")].join("\n"), "c/x.md")).toThrow(
      "the front matter is not a mapping of from to a list of sections",
    );
  });

  it("reads a tree, written as a flowchart with drawing: tree, and the tags on its nodes", () => {
    // GIVEN: input(string)
    const front = ["---", "from:", "  - m/a.md#式", "drawing: tree", "tags:", "  a:", "    - 解決済み", "---", ""];
    const markdown = [...front, fence('flowchart TD\n  p["+"] --> a["a"]')].join("\n");

    // WHEN
    const result = parseModel(markdown, "m/t.md");

    // THEN
    expect(result).toEqual({
      id: "m/t.md",
      module: "m",
      from: ["m/a.md#式"],
      kind: "tree",
      source: 'flowchart TD\n  p["+"] --> a["a"]',
      tags: { a: ["解決済み"] },
    });
  });

  it.each([
    ["another drawing", ["drawing: links"], "flowchart TD\n  a --> b", "drawing is not tree"],
    ["tags without drawing: tree", ["tags:", "  a: [x]"], "flowchart TD\n  a --> b", "tags are for a tree"],
    ["a tree written as another diagram", ["drawing: tree"], "classDiagram\n  class A", "written as a flowchart"],
    ["tags that are not lists", ["drawing: tree", "tags:", "  a: x"], "flowchart TD\n  a --> b", "tags is not a"],
    ["an empty list of tags", ["drawing: tree", "tags:", "  a: []"], "flowchart TD\n  a --> b", "tags is not a"],
    ["an unknown key", ["title: x"], "flowchart TD\n  a --> b", "is not a mapping of from to a list of sections"],
  ])("throws for %s", (_, lines, source, expected) => {
    // GIVEN: input(string)
    const markdown = ["---", "from:", "  - m/a.md#式", ...lines, "---", "", fence(source)].join("\n");

    // WHEN
    const result = () => parseModel(markdown, "m/t.md");

    // THEN
    expect(result).toThrow(expected);
  });

  it("reads the names of the states and the words of the part to place the diagram at", () => {
    // GIVEN: input(string)
    const front = ["---", "from:", "  - m/a.md#流れ", "states:", "  none: エントリなし", "at: 失敗", "---", ""];

    // WHEN
    const result = parseModel([...front, fence("stateDiagram-v2\n  [*] --> none")].join("\n"), "c/s.md");

    // THEN
    expect(result).toMatchObject({ kind: "stateDiagram", states: { none: "エントリなし" }, at: "失敗" });
  });

  it("reads one table in place of a mermaid block, keeping its Markdown as the source", () => {
    // GIVEN: input(string)
    const table = ["| 欄 | 大きさ | 意味 |", "| --- | --- | --- |", "| a | 1 | x |"].join("\n");

    // WHEN
    const result = parseModel(model(`${table}\n`), "c/t.md");

    // THEN
    expect(result).toEqual({ id: "c/t.md", module: "c", from: ["m/a.md#流れ"], kind: "table", source: table });
  });

  it("throws for names of states on a diagram of another kind or on a table, and names that are not words", () => {
    // GIVEN: input(string)
    const front = (line: string) => ["---", "from:", "  - m/a.md#流れ", line, "---", ""].join("\n");
    const table = ["| a |", "| --- |", "| 1 |"].join("\n");

    // WHEN
    // THEN
    expect(() => parseModel(`${front("states: { a: x }")}${fence("flowchart LR\n  a")}`, "c/x.md")).toThrow(
      "models/c/x.md: states names the states of no state diagram",
    );
    expect(() => parseModel(`${front("states: { a: x }")}${table}\n`, "c/x.md")).toThrow(
      "models/c/x.md: states names the states of no state diagram",
    );
    expect(() => parseModel(`${front("states: { a: 1 }")}${fence("stateDiagram-v2\n  [*] --> a")}`, "c/x.md")).toThrow(
      "models/c/x.md: states is not a mapping of states to names",
    );
  });

  it("reads outside, the boxes and the frames of a flowchart keyed by their ids with the slugs of their modules", () => {
    // GIVEN: input(string)
    const front = ["---", "from:", "  - m/a.md#流れ", "outside:", "  E: storage", "---", ""];

    // WHEN
    const result = parseModel([...front, fence("flowchart LR\n  D --> E")].join("\n"), "dict/e.md");

    // THEN
    expect(result).toMatchObject({ kind: "flowchart", outside: { E: "storage" } });
  });

  it("throws for outside on a diagram that is not a flowchart, on a tree or on a table, and for outside that is not a mapping of boxes to slugs", () => {
    // GIVEN: input(string)
    const front = (lines: string[]) => ["---", "from:", "  - m/a.md#流れ", ...lines, "---", ""].join("\n");
    const outside = ["outside: { E: storage }"];
    const table = ["| a |", "| --- |", "| 1 |"].join("\n");
    const unboxed = "models/c/x.md: outside names the boxes of no flowchart (a tree is not one)";

    // WHEN
    // THEN
    expect(() => parseModel(`${front(outside)}${fence("sequenceDiagram\n  A->>E: x")}`, "c/x.md")).toThrow(unboxed);
    expect(() =>
      parseModel(`${front(["drawing: tree", ...outside])}${fence("flowchart TD\n  D --> E")}`, "c/x.md"),
    ).toThrow(unboxed);
    expect(() => parseModel(`${front(outside)}${table}\n`, "c/x.md")).toThrow(unboxed);
    expect(() => parseModel(`${front(["outside: [E]"])}${fence("flowchart LR\n  D --> E")}`, "c/x.md")).toThrow(
      "models/c/x.md: outside is not a mapping of boxes to whose they are",
    );
  });

  it("reads replaces, the id of the sequence diagram of the specification a sequence diagram replaces", () => {
    // GIVEN: input(string)
    const markdown = ["---", "from:", "  - m/a.md#流れ", "replaces: m/a.md#流れ", "---", ""].join("\n");

    // WHEN
    const result = parseModel(`${markdown}${fence("sequenceDiagram\n  A->>B: x")}`, "c/x.md");

    // THEN
    expect(result.replaces).toBe("m/a.md#流れ");
  });

  it("throws for replaces on a model that is not a sequence diagram, and for replaces that is not an id", () => {
    // GIVEN: input(string)
    const front = (line: string) => ["---", "from:", "  - m/a.md#流れ", line, "---", ""].join("\n");
    const replaces = front("replaces: m/a.md#流れ");
    const table = ["| a |", "| --- |", "| 1 |"].join("\n");
    const unsequenced = "models/c/x.md: replaces is for a sequence diagram";

    // WHEN
    // THEN
    expect(() => parseModel(`${replaces}${fence("flowchart TD\n  D --> E")}`, "c/x.md")).toThrow(unsequenced);
    expect(() => parseModel(`${replaces}${table}\n`, "c/x.md")).toThrow(unsequenced);
    expect(() =>
      parseModel(`${front("replaces: [m/a.md#流れ]")}${fence("sequenceDiagram\n  A->>B: x")}`, "c/x.md"),
    ).toThrow("models/c/x.md: replaces is not the id of a diagram");
  });

  it("reads the sections of from in documents the site does not show as unshownFrom, out of from", () => {
    // GIVEN: input(string)
    const unshown = "003_dispatcher/reference/command_dispatcher_spec.md#Expect ブロック";
    const front = ["---", "from:", "  - m/a.md#流れ", `  - ${unshown}`, "  - m/a.md#規則", "---", ""].join("\n");

    // WHEN
    const drawn = parseModel(`${front}${fence("sequenceDiagram\n  A->>B: x")}`, "c/x.md");
    const played = parseModel(`${front}${["```json", '{ "draw": "stack" }', "```"].join("\n")}`, "c/y.md");

    // THEN
    expect([drawn.from, drawn.unshownFrom]).toEqual([["m/a.md#流れ", "m/a.md#規則"], [unshown]]);
    expect([played.from, played.unshownFrom]).toEqual([["m/a.md#流れ", "m/a.md#規則"], [unshown]]);
  });

  it("throws when the first section of from is of a document the site does not show", () => {
    // GIVEN: input(string)
    const unshown = "003_dispatcher/reference/command_dispatcher_spec.md#Expect ブロック";
    const front = ["---", "from:", `  - ${unshown}`, "  - m/a.md#流れ", "---", ""].join("\n");

    // WHEN
    // THEN
    expect(() => parseModel(`${front}${fence("sequenceDiagram\n  A->>B: x")}`, "c/x.md")).toThrow(
      `models/c/x.md: the first section of from, ${unshown}, is of a document the site does not show`,
    );
  });
});

describe("readModels", () => {
  it("reads the Markdown files of each module's directory by their ids", () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "models-"));
    mkdirSync(join(dir, "conn"));
    writeFileSync(join(dir, "conn", "b.md"), model(fence("graph LR\n  a --> b")));
    writeFileSync(join(dir, "conn", "a.md"), model(fence("classDiagram\n  class A")));
    writeFileSync(join(dir, "conn", "notes.txt"), "");

    // WHEN
    const result = readModels(dir).map(({ id, kind }) => [id, kind]);

    // THEN
    expect(result).toEqual([
      ["conn/a.md", "classDiagram"],
      ["conn/b.md", "flowchart"],
    ]);
  });

  it("reads the files of the directories under a module's directory as models of the module", () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "models-"));
    mkdirSync(join(dir, "storage", "buffer"), { recursive: true });
    writeFileSync(join(dir, "storage", "buffer", "lru.md"), model(fence("graph LR\n  a --> b")));
    writeFileSync(join(dir, "storage", "a.md"), model(fence("classDiagram\n  class A")));

    // WHEN
    const result = readModels(dir).map(({ id, module }) => [id, module]);

    // THEN
    expect(result).toEqual([
      ["storage/a.md", "storage"],
      ["storage/buffer/lru.md", "storage"],
    ]);
  });
});

describe("classNames", () => {
  it("lists the classes of a class diagram, Japanese names included", async () => {
    // WHEN
    const result = await classNames('classDiagram\n  class サーバー\n  サーバー "1" o-- "0..*" 接続 : 持つ');

    // THEN
    expect(result).toEqual(["サーバー", "接続"]);
  });
});
