import { describe, expect, it } from "vite-plus/test";
import { type FadedBox, fadedBoxes } from "./faded-boxes.ts";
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
    const result = fadedBoxes(flowchart, outside, "parser");

    // THEN
    expect(result).toEqual({ boxes: expected, errors: [] });
  });

  it("lists, drawing none faded, an id that is no box or frame, one inside a frame outside names, a slug of no module and the slug of the flowchart's own module", () => {
    // GIVEN: input(Record<string, string>)
    const outside = { nowhere: "storage", session: "session", read: "session", engine: "nothing", make: "parser" };

    // WHEN
    const result = fadedBoxes(flowchart, outside, "parser");

    // THEN
    expect(result).toEqual({
      boxes: [],
      errors: [
        "outside: nowhere is no box or frame of the flowchart",
        "outside: read is inside the frame session, which outside names",
        "outside: nothing is no module's slug",
        "outside: make is of parser, the module the flowchart is of",
      ],
    });
  });
});
