import { describe, expect, it } from "vite-plus/test";
import { parseSyntax } from "../../extract/syntax-model.ts";
import { layoutRule, type Measure, shape } from "./syntax-layout.ts";
import { sizes } from "./syntax-parts.ts";

const measure: Measure = (text) => text.length * 8;
const body = (source: string) => {
  const [rule] = parseSyntax(source, "m");
  if (!rule) throw new Error("no rule");
  return rule.body;
};

describe("shape", () => {
  it("draws x (y x)* as x repeated with y between two times", () => {
    // GIVEN
    const node = body("a ::= key ( ',' key )*");

    // WHEN
    const shaped = shape(node);

    // THEN
    expect(shaped).toEqual({
      kind: "loop",
      item: { kind: "rule", name: "key" },
      separator: { kind: "word", text: "," },
    });
  });

  it("keeps a repeat whose last part is not the part before it, and a repeat of one part", () => {
    // GIVEN
    const node = body("a ::= key ( ',' other )* 'X'*");

    // WHEN
    const shaped = shape(node);

    // THEN
    expect(shaped).toEqual({
      kind: "sequence",
      items: [
        { kind: "rule", name: "key" },
        {
          kind: "optional",
          item: {
            kind: "loop",
            item: {
              kind: "sequence",
              items: [
                { kind: "word", text: "," },
                { kind: "rule", name: "other" },
              ],
            },
          },
        },
        { kind: "optional", item: { kind: "loop", item: { kind: "word", text: "X" } } },
      ],
    });
  });

  it("draws a repeat of one or more times as a loop that cannot be left out", () => {
    // GIVEN
    const node = body("a ::= ( 'WHEN' expr )+");

    // WHEN
    const shaped = shape(node);

    // THEN
    expect(shaped.kind).toBe("loop");
  });
});

describe("layoutRule", () => {
  it("lays the boxes of a row left to right on one line, between the marks of the start and the end", () => {
    // GIVEN
    const node = body("a ::= simple_statement ';' END_OF_INPUT");

    // WHEN
    const drawing = layoutRule(node, measure, 2000);

    // THEN
    const { boxes } = drawing;
    expect(boxes.map((found) => [found.kind, found.text])).toEqual([
      ["rule", "simple_statement"],
      ["word", ";"],
      ["token", "END_OF_INPUT"],
    ]);
    expect(new Set(boxes.map((found) => found.y + sizes.boxHeight / 2))).toEqual(new Set([drawing.line]));
    expect(boxes.every((found, index) => index === 0 || found.x > (boxes[index - 1]?.x ?? 0))).toBe(true);
    expect(drawing.exit).toBe(drawing.line);
    expect(drawing.width).toBe(Math.max(...boxes.map((found) => found.x + found.width)) + 8 + 2);
  });

  it("puts the first alternative on the line and the others below it, none overlapping", () => {
    // GIVEN
    const node = body("a ::= END_OF_INPUT | simple_statement ';' END_OF_INPUT? | simple_statement END_OF_INPUT");

    // WHEN
    const { boxes, line } = layoutRule(node, measure, 2000);

    // THEN
    expect(boxes[0]?.y).toBe(line - sizes.boxHeight / 2);
    const rows = [...new Set(boxes.map((found) => found.y))];
    expect(rows).toHaveLength(3);
    expect(rows.every((top, index) => index === 0 || top - (rows[index - 1] ?? 0) >= sizes.boxHeight)).toBe(true);
  });

  it("wraps a row wider than the room into rows below one another, each within the room", () => {
    // GIVEN
    const node = body("a ::= 'CREATE' 'TABLE' opt_if_not_exists table_ident '(' table_element_list ')'");

    // WHEN
    const drawing = layoutRule(node, measure, 360);

    // THEN
    expect(drawing.width).toBeLessThanOrEqual(360);
    expect(new Set(drawing.boxes.map((found) => found.y)).size).toBeGreaterThan(1);
    expect(drawing.exit).toBeGreaterThan(drawing.line);
    expect(drawing.boxes.map((found) => found.text)).toEqual([
      "CREATE",
      "TABLE",
      "opt_if_not_exists",
      "table_ident",
      "(",
      "table_element_list",
      ")",
    ]);
  });

  it("draws a separator on the line back of a repeat, with an arrow pointing back beside it", () => {
    // GIVEN
    const node = body("a ::= key ( ',' key )*");

    // WHEN
    const { boxes, arrows, line } = layoutRule(node, measure, 2000);

    // THEN
    const [item, separator] = boxes;
    expect(separator?.text).toBe(",");
    expect((separator?.y ?? 0) - (item?.y ?? 0)).toBeGreaterThan(sizes.boxHeight);
    expect(arrows).toHaveLength(1);
    expect(arrows[0]?.y).toBeGreaterThan(line);
    expect(arrows[0]?.x).toBeGreaterThan((separator?.x ?? 0) + (separator?.width ?? 0));
  });

  it.each([2000, 320])("keeps every box inside the drawing and apart from the others when %i pixels wide", (width) => {
    // GIVEN
    const rules = parseSyntax(
      [
        "a ::= 'GRANT' ( privilege ( ',' privilege )* | 'ALL' 'PRIVILEGES'? ) 'ON' grant_ident 'TO' user_list",
        "      ( 'WITH' 'GRANT' 'OPTION' )?",
        "b ::= ( 'ON' 'UPDATE' delete_option ( 'ON' 'DELETE' delete_option )?",
        "      | 'ON' 'DELETE' delete_option ( 'ON' 'UPDATE' delete_option )? )?",
        "c ::= bit_expr 'NOT'? 'LIKE' simple_expr ( 'ESCAPE' simple_expr )? | ( 'WHEN' expr 'THEN' expr )+",
      ].join("\n"),
      "m",
    );

    // WHEN
    const drawings = rules.map((rule) => layoutRule(rule.body, measure, width));

    // THEN
    for (const drawing of drawings) {
      expect(drawing.width).toBeLessThanOrEqual(width);
      const { boxes } = drawing;
      for (const [index, one] of boxes.entries()) {
        expect(one.x >= 0 && one.y >= 0 && one.x + one.width <= drawing.width).toBe(true);
        expect(one.y + sizes.boxHeight <= drawing.height).toBe(true);
        for (const other of boxes.slice(index + 1)) {
          const apart =
            one.x + one.width <= other.x ||
            other.x + other.width <= one.x ||
            one.y + sizes.boxHeight <= other.y ||
            other.y + sizes.boxHeight <= one.y;
          expect(apart).toBe(true);
        }
      }
    }
  });

  it("puts a caption above its box, widening the box to the caption", () => {
    // GIVEN
    const node = body(`a ::= ident "スキーマ名を書く"`);

    // WHEN
    const { boxes } = layoutRule(node, measure, 2000);

    // THEN
    expect(boxes).toEqual([expect.objectContaining({ text: "ident", caption: "スキーマ名を書く", width: 8 * 8 + 20 })]);
  });
});
