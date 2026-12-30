import { describe, expect, it } from "vite-plus/test";
import { broken, breaksOf, changedLines } from "./breaks";

/** What the code becomes with each break, one after another. */
const allBroken = (code: string): string[] => breaksOf("a.ts", code).map((one) => broken(code, one));

describe("breaksOf", () => {
  it.each([
    ["a condition", "const x = a ? b : c;", ["const x = true ? b : c;", "const x = false ? b : c;"]],
    ["a comparison", "const x = a < b;", ["const x = a <= b;"]],
    ["a logical operator", "const x = a && b;", ["const x = a || b;"]],
    ["a negation", "const x = !a;", ["const x = !!a;"]],
    ["a number", "const x = 1;", ["const x = 2;"]],
    ["a boolean", "const x = true;", ["const x = false;"]],
    ["a method", "const x = a.some(b);", ["const x = a.every(b);"]],
    ["a filter", "const x = a.filter(b).length;", ["const x = a.length;"]],
    ["a spread of what an expression makes", "const x = [...f(a), b];", ["const x = [...[], b];"]],
    ["a statement", "f(a);", [";"]],
    ["a case of a switch", "switch (a) { case b: throw c; }", ["switch (a) { case b: break; }"]],
  ])("breaks %s", (_, code, expected) => {
    // GIVEN the code of the case

    // WHEN
    const results = allBroken(code);

    // THEN
    expect(results).toEqual(expected);
  });

  it.each([
    ["the text of a step", 'const x = { text: a ? "b" : "c", note: f(1), focus: { at: 1 } };'],
    ["a choice between two texts", 'const x = a ? "ある" : `${b + 1} は無い`;'],
    ["a function that makes a text", 'const f = (a) => { if (a > 1) return "多い"; return "少ない"; };'],
    ["the text of a step that is set later", "step.result = f(1);"],
    ["a condition that only throws", 'if (a) throw new Error("b");'],
    ["a type", "type X = 1 | true;"],
  ])("does not break %s", (_, code) => {
    // GIVEN the code of the case

    // WHEN
    const breaks = breaksOf("a.ts", code);

    // THEN
    expect(breaks).toEqual([]);
  });

  it("breaks the choice of a part of the model, though its ID holds Japanese", () => {
    // GIVEN
    const code = 'const x = { part: a ? "rows.末尾のページ" : "rows.先頭のページ" };';

    // WHEN
    const breaks = breaksOf("a.ts", code);

    // THEN
    expect(breaks.map(({ old, text }) => [old, text])).toEqual([
      ["a", "true"],
      ["a", "false"],
    ]);
  });

  it("breaks what a function does before it returns a text", () => {
    // GIVEN
    const code = 'function f(a) { a.commit(); return "確定した"; }';

    // WHEN
    const results = allBroken(code);

    // THEN
    expect(results).toEqual(['function f(a) { ; return "確定した"; }']);
  });

  it("breaks a condition that throws when it calls a function", () => {
    // GIVEN
    const code = "if (!locks(a)) throw b;";

    // WHEN
    const results = allBroken(code);

    // THEN
    expect(results).toEqual(["if (!!locks(a)) throw b;", "if (true) throw b;", "if (false) throw b;"]);
  });

  it("breaks a filter on the line of the filter, below the line of the list", () => {
    // GIVEN
    const code = "const a = list\n  .filter(b)\n  .length;";

    // WHEN
    const breaks = breaksOf("a.ts", code, (line) => line === 2);

    // THEN
    expect(breaks.map(({ line, old, text }) => [line, old, text])).toEqual([[2, ".filter(b)", ""]]);
  });

  it("breaks a statement of several lines when any of its lines is chosen, but not for a text in it", () => {
    // GIVEN
    const code = "show({\n  note: `${a} を消す`,\n  part: b,\n});";

    // WHEN
    const [forPart, forNote] = [3, 2].map((chosen) => breaksOf("a.ts", code, (line) => line === chosen));

    // THEN
    expect(forPart.map(({ line, text }) => [line, text])).toEqual([[1, ";"]]);
    expect(forNote).toEqual([]);
  });

  it("breaks only the chosen lines", () => {
    // GIVEN
    const code = "const a = 1;\nconst b = 2;\nconst c = 3;\n";

    // WHEN
    const breaks = breaksOf("a.ts", code, (line) => line === 2);

    // THEN
    expect(breaks.map(({ line, old, text }) => [line, old, text])).toEqual([[2, "2", "3"]]);
  });
});

describe("changedLines", () => {
  it("names the added and the changed lines of each file, and none where lines were only removed", () => {
    // GIVEN
    const diff = [
      "--- a/one.ts",
      "+++ b/one.ts",
      "@@ -1 +1 @@ function f() {",
      "@@ -5,0 +6,3 @@",
      "@@ -9,2 +12,0 @@",
      "--- a/two.ts",
      "+++ b/two.ts",
      "@@ -2,2 +2 @@",
    ].join("\n");

    // WHEN
    const lines = changedLines(diff);

    // THEN
    expect([...lines].map(([file, set]) => [file, [...set]])).toEqual([
      ["one.ts", [1, 6, 7, 8]],
      ["two.ts", [2]],
    ]);
  });
});
