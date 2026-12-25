import { describe, expect, it } from "vite-plus/test";
import { graphOf } from "./graph";
import { model, type Flow, type Model, type Rule } from "./types";

const flow = (steps: Flow["steps"]): Flow => ({
  of: "e",
  name: "flow",
  steps,
  source: { section: "s", lines: [1] },
});
const modelOf = (steps: Flow["steps"], rules: Record<string, Rule> = {}): Model => ({
  ...model,
  flows: { f: flow(steps) },
  rules,
});

describe("graphOf", () => {
  it("puts consecutive actions into one box when grouped", () => {
    // GIVEN
    const input = modelOf({
      a: { kind: "action", text: "A", next: "b" },
      b: { kind: "action", text: "B", next: "c" },
      c: { kind: "decision", question: "C", yes: "d", no: "e" },
      d: { kind: "action", text: "D" },
      e: { kind: "action", text: "E" },
    });

    // WHEN
    const { boxes, arrows } = graphOf(input, "f", true);

    // THEN
    expect(boxes.map((box) => box.lines.map((line) => line.step))).toEqual([["a", "b"], ["c"], ["d"], ["e"]]);
    expect(arrows.map(({ from, to, kind }) => [from, to, kind])).toEqual([
      ["a", "c", "next"],
      ["c", "d", "yes"],
      ["c", "e", "no"],
    ]);
  });

  it("starts a new box at a step that is reached from two steps", () => {
    // GIVEN
    const input = modelOf({
      a: { kind: "decision", question: "A", yes: "b", no: "c" },
      b: { kind: "action", text: "B", next: "d" },
      c: { kind: "action", text: "C", next: "d" },
      d: { kind: "action", text: "D" },
    });

    // WHEN
    const { boxes } = graphOf(input, "f", true);

    // THEN
    expect(boxes.map((box) => box.id)).toEqual(["a", "b", "c", "d"]);
  });

  it("keeps the arrow of a step that goes back to an earlier one", () => {
    // GIVEN
    const input = modelOf({
      a: { kind: "action", text: "A", next: "b" },
      b: { kind: "decision", question: "B", yes: "d", no: "c" },
      c: { kind: "action", text: "C", next: "a" },
      d: { kind: "action", text: "D" },
    });

    // WHEN
    const { arrows } = graphOf(input, "f", true);

    // THEN
    expect(arrows).toContainEqual({ id: "c-next-a", from: "c", to: "a", kind: "next" });
  });

  it("draws the answer the flow does not state as a box of its own", () => {
    // GIVEN
    const input = modelOf({
      a: { kind: "decision", question: "A", yes: "b" },
      b: { kind: "action", text: "B" },
    });

    // WHEN
    const { boxes, arrows } = graphOf(input, "f", true);

    // THEN
    expect(boxes.filter((box) => box.kind === "unstated").map((box) => box.id)).toEqual(["a:no"]);
    expect(arrows.find((arrow) => arrow.kind === "no")?.to).toBe("a:no");
  });

  it("draws a rule that sends the flow to another step as an arrow from the step the rule details", () => {
    // GIVEN
    const steps: Flow["steps"] = {
      a: { kind: "action", text: "A", next: "b" },
      b: { kind: "action", text: "B", next: "c" },
      c: { kind: "action", text: "C" },
    };
    const rule: Rule = {
      of: "e",
      shape: "reaction",
      links: [
        { to: "flows.f", part: "steps.a", as: "refines" },
        { to: "flows.f", part: "steps.c", as: "next", from: "rows.1" },
        { to: "flows.f", part: "steps.c", as: "next", from: "rows.2" },
      ],
    };

    // WHEN
    const { boxes, arrows } = graphOf(modelOf(steps, { r: rule }), "f", true);

    // THEN
    expect(arrows.filter((arrow) => arrow.kind === "rule")).toEqual([
      { id: "a-rule-c", from: "a", to: "c", kind: "rule", rule: "r" },
    ]);
    expect(boxes.map((box) => box.id)).toEqual(["a", "b", "c"]);
  });

  it.each(Object.keys(model.flows))("holds every step of %s once, each reachable from the start", (flowId) => {
    // GIVEN
    const steps = Object.keys(model.flows[flowId].steps);

    for (const grouped of [true, false]) {
      // WHEN
      const { boxes, arrows } = graphOf(model, flowId, grouped);

      // THEN
      expect(boxes.flatMap((box) => box.lines.map((line) => line.step)).sort()).toEqual([...steps].sort());
      const reached = new Set(boxes.filter((box) => box.isStart).map((box) => box.id));
      for (const id of reached) for (const arrow of arrows) if (arrow.from === id) reached.add(arrow.to);
      expect(reached.size).toBe(boxes.length);
    }
  });
});
