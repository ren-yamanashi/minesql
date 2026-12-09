import { describe, expect, it } from "vite-plus/test";
import type { ModelDiagram } from "../extract/models.ts";
import { pageTimelines } from "./timelines.ts";

const model = (id: string, from: string[], lines: string[]): ModelDiagram => ({
  id,
  module: "m",
  from,
  kind: "timeline",
  source: lines.join("\n"),
});

const oneFlow = [
  "timeline:",
  "  participants: [C, S]",
  "  flows:",
  "    - title: 流れ",
  "      messages: [{ from: C, to: S, text: 要求, at: 0 }]",
];

describe("pageTimelines", () => {
  it("places the model at the first of its sections with its title and the flows it reads", () => {
    // GIVEN
    const sections = [
      { id: "d.md#後", at: 40 },
      { id: "d.md#前", at: 10 },
    ];

    // WHEN
    const result = pageTimelines([model("m/a.md", ["d.md#後", "d.md#前"], oneFlow)], { "m/a.md": "題" }, sections, "m");

    // THEN
    expect(result).toEqual({
      timelines: [
        {
          id: "m/a.md",
          title: "題",
          at: 40,
          from: ["d.md#後", "d.md#前"],
          participants: ["C", "S"],
          flows: [{ title: "流れ", messages: [{ from: "C", to: "S", text: "要求", at: 0, takes: 1 }], notes: [] }],
        },
      ],
      errors: [],
    });
  });

  it("lists every mismatch of the titles, the sections and the models", () => {
    // GIVEN
    const models = [
      model("m/a.md", ["d.md#節", "d.md#ない"], oneFlow),
      model("m/b.md", ["d.md#節"], ["timeline:", "  participants: [C, S]"]),
    ];

    // WHEN
    const result = pageTimelines(models, { "m/b.md": "題", "m/c.md": "題" }, [{ id: "d.md#節", at: 0 }], "m");

    // THEN
    expect(result.timelines).toEqual([]);
    expect(result.errors).toEqual([
      "m timelines: m/c.md is not a model of a timeline",
      "m timelines: no title for m/a.md",
      "m timelines m/a.md: d.md#ない is not a section of the page",
      "models/m/b.md flows: not a list with an entry",
    ]);
  });

  it("leaves out the models of other kinds", () => {
    // GIVEN
    const links: ModelDiagram = { id: "m/l.md", module: "m", from: [], kind: "links", source: "" };

    // WHEN
    const result = pageTimelines([links], undefined, [], "m");

    // THEN
    expect(result).toEqual({ timelines: [], errors: [] });
  });
});
