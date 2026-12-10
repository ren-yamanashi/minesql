import { describe, expect, it } from "vite-plus/test";
import { type FadedBox, fadedBoxes, type FlowOwner } from "./faded-boxes.ts";
import type { Flowchart } from "./types.ts";

const flowchart: Flowchart = {
  direction: "TB",
  vertices: [
    { id: "make", label: "SQL コマンドを作る", shape: "box" },
    { id: "prepare", label: "プリペアする", shape: "box" },
    { id: "execute", label: "実行する", shape: "box" },
    { id: "read", label: "行を読む", shape: "box" },
    { id: "engine", label: "ストレージエンジン", shape: "box" },
  ],
  edges: [
    { from: "make", to: "prepare" },
    { from: "prepare", to: "execute" },
    { from: "execute", to: "read" },
    { from: "read", to: "engine" },
  ],
  subgraphs: [
    { id: "session", label: "内部セッション", members: ["prepare", "run"] },
    { id: "run", label: "実行", members: ["execute", "read"] },
  ],
};

const parser: FlowOwner = { module: "parser", parts: [] };
const boundary: FlowOwner = {
  module: "storage",
  part: "storage/boundary",
  parts: ["storage/boundary", "storage/btree"],
};

describe("fadedBoxes", () => {
  it("draws faded, in the color of the module of each slug made pale, the boxes outside names and the boxes and frames inside a frame it names", () => {
    // GIVEN: input(Record<string, string>)
    const outside = { session: "session", engine: "storage" };

    // GIVEN: output(FadedBox[])
    const expected: FadedBox[] = [
      { id: "session", color: "m_session_faded" },
      { id: "prepare", color: "m_session_faded" },
      { id: "run", color: "m_session_faded" },
      { id: "execute", color: "m_session_faded" },
      { id: "read", color: "m_session_faded" },
      { id: "engine", color: "m_storage_faded" },
    ];

    // WHEN
    const result = fadedBoxes(flowchart, outside, parser);

    // THEN
    expect(result).toEqual({ boxes: expected, errors: [] });
  });

  it("draws a box of no module in the neutral color made pale, and on a part's page another part of the module in the module's color made pale", () => {
    // GIVEN: input(Record<string, string>)
    const outside = { make: "external", engine: "storage/btree" };

    // WHEN
    const result = fadedBoxes(flowchart, outside, boundary);

    // THEN
    expect(result).toEqual({
      boxes: [
        { id: "make", color: "faded" },
        { id: "engine", color: "m_storage_faded" },
      ],
      errors: [],
    });
  });

  it("lists, drawing none faded, an id that is no box or frame, one inside a frame outside names, a value that names nothing and the module of the page", () => {
    // GIVEN: input(Record<string, string>)
    const outside = { nowhere: "storage", session: "session", read: "session", engine: "nothing", make: "parser" };

    // WHEN
    const result = fadedBoxes(flowchart, outside, parser);

    // THEN
    expect(result).toEqual({
      boxes: [],
      errors: [
        "nowhere is no box or frame of the flowchart",
        "read is inside the frame session, which outside names",
        "engine is of nothing, which is no module's slug, external or a part of parser",
        "make is of parser, the module of the page",
      ],
    });
  });

  it("lists the part of the page, a part of another module than the page's, and a part of the module on a page of no part", () => {
    // GIVEN: input(Record<string, string>)
    const outside = { make: "storage/boundary", engine: "parser/lexer" };

    // WHEN
    const onPart = fadedBoxes(flowchart, outside, boundary);
    const onModule = fadedBoxes(flowchart, { engine: "storage/btree" }, { module: "storage", parts: boundary.parts });

    // THEN
    expect([onPart, onModule]).toEqual([
      {
        boxes: [],
        errors: [
          "make is of storage/boundary, the part of the page",
          "engine is of parser/lexer, which is no module's slug, external or a part of storage",
        ],
      },
      { boxes: [], errors: ["engine is of storage/btree, a part of storage, on a page of no part"] },
    ]);
  });
});
