import { describe, expect, it } from "vite-plus/test";
import { models } from "../../../model/model";
import { chartOf, type Flow } from "./chart";

const flows = Object.entries(models).flatMap(([module, model]) =>
  Object.entries(model.flows as unknown as Record<string, Flow>).map(([id, flow]): [string, Flow] => [
    `${module} ${id}`,
    flow,
  ]),
);

describe("chartOf", () => {
  it("has a flow of the models to draw", () => {
    // WHEN
    const count = flows.length;

    // THEN
    expect(count).toBeGreaterThan(0);
  });

  it("draws an action as a box and a decision as a diamond, with はい and いいえ on the arrows of the decision", () => {
    // GIVEN
    const flow: Flow = {
      steps: {
        look: { kind: "action", text: "探す", next: "found" },
        found: { kind: "decision", question: "見つかったか", yes: "take", no: "look" },
        take: { kind: "action", text: "取る" },
      },
    };

    // WHEN
    const { nodes, arrows } = chartOf(flow);

    // THEN
    expect(nodes).toEqual([
      { id: "look", shape: "box", text: "探す" },
      { id: "found", shape: "diamond", text: "見つかったか" },
      { id: "take", shape: "box", text: "取る" },
    ]);
    expect(arrows.map(({ from, to, label }) => [from, to, label])).toEqual([
      ["look", "found", undefined],
      ["found", "take", "はい"],
      ["found", "look", "いいえ"],
    ]);
  });

  it("draws the one arrow of a decision that goes on by one answer only", () => {
    // GIVEN
    const flow: Flow = {
      steps: {
        first: { kind: "decision", question: "最初か", yes: "note" },
        note: { kind: "action", text: "控える" },
      },
    };

    // WHEN
    const { arrows } = chartOf(flow);

    // THEN
    expect(arrows.map(({ from, to, label }) => [from, to, label])).toEqual([["first", "note", "はい"]]);
  });
});

describe.each(flows)("chartOf: %s", (_, flow) => {
  it("draws every step once, as a box or a diamond that says what the step says", () => {
    // GIVEN
    const steps = Object.entries(flow.steps);
    const actions = steps.filter(([, { kind }]) => kind === "action").map(([id, { text }]) => [id, "box", text]);
    const decisions = steps
      .filter(([, { kind }]) => kind === "decision")
      .map(([id, { question }]) => [id, "diamond", question]);

    // WHEN
    const drawn = chartOf(flow).nodes.map(({ id, shape, text }) => [id, shape, text]);

    // THEN
    expect(drawn.toSorted()).toEqual([...actions, ...decisions].toSorted());
    expect(drawn.map(([id]) => id)).toEqual(Object.keys(flow.steps));
  });

  it("draws every next, yes and no of every step as one arrow to the step that it names", () => {
    // GIVEN
    const steps = Object.entries(flow.steps);
    const waysOn = [
      ...steps.filter(([, { next }]) => next !== undefined).map(([id, { next }]) => [id, next, "next", undefined]),
      ...steps.filter(([, { yes }]) => yes !== undefined).map(([id, { yes }]) => [id, yes, "yes", "はい"]),
      ...steps.filter(([, { no }]) => no !== undefined).map(([id, { no }]) => [id, no, "no", "いいえ"]),
    ];

    // WHEN
    const { nodes, arrows } = chartOf(flow);

    // THEN
    expect(arrows.map(({ from, to, way, label }) => [from, to, way, label]).toSorted()).toEqual(waysOn.toSorted());
    expect(new Set(arrows.map(({ id }) => id)).size).toBe(arrows.length);
    expect(arrows.filter(({ to }) => !nodes.some(({ id }) => id === to))).toEqual([]);
  });
});
