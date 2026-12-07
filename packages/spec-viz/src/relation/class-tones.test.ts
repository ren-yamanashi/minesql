import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import type { UiTexts } from "../../site/ui-texts.ts";
import { classNode, toneClasses, toneColors } from "./class-tones.ts";

const words: UiTexts["classes"] = { class: "class", described: "{name}: {description}" };

function drawn() {
  const { window } = new JSDOM(
    [
      '<svg id="flow-3">',
      '<g class="node" id="flow-3-classId-サーバー-0"></g>',
      '<g class="node" id="flow-3-classId-内部セッション-1"></g>',
      "</svg>",
    ].join(""),
  );
  const svg = window.document.querySelector("svg");
  if (!svg) throw new Error("no svg");
  return svg;
}

describe("toneColors", () => {
  it("fills the module's element with its color, a nested box with its layer, and another module's faded", () => {
    // WHEN
    const result = [
      toneColors({ kind: "accent" }),
      toneColors({ kind: "layer", depth: 6 }),
      toneColors({ kind: "faded", color: "m_session_faded" }).text,
    ];

    // THEN
    expect(result).toEqual([
      { fill: "var(--accent)", text: "var(--on-accent)" },
      { fill: "var(--accent-layer-4)", text: "var(--text)" },
      "var(--text-secondary)",
    ]);
  });
});

describe("classNode", () => {
  it("finds the box of the class by its name, not the box of a class whose name ends with it", () => {
    // GIVEN
    const svg = drawn();

    // WHEN
    const result = [classNode(svg, "サーバー")?.id, classNode(svg, "セッション")?.id];

    // THEN
    expect(result).toEqual(["flow-3-classId-サーバー-0", undefined]);
  });
});

describe("toneClasses", () => {
  it("fills every class, and gives a hint to the classes with a description", () => {
    // GIVEN
    const svg = drawn();
    const classes = [
      { name: "サーバー", tone: { kind: "layer" as const, depth: 2 }, description: ["`kill` に使う"] },
      { name: "内部セッション", tone: { kind: "accent" as const }, description: [] },
    ];

    // WHEN
    const result = toneClasses(svg, "d", classes, words);

    // THEN
    expect(result.map(({ hint, label }) => [hint, label])).toEqual([
      [
        { id: "d#サーバー", title: "サーバー", html: "<ul><li><code>kill</code> に使う</li></ul>" },
        "サーバー: kill に使う",
      ],
    ]);
    expect(svg.querySelectorAll(".class-toned")).toHaveLength(2);
  });
});
