import { describe, expect, it } from "vite-plus/test";
import type { StateTransition } from "../../extract/state-diagram.ts";
import { walkStates } from "./walk.ts";

const transitions: StateTransition[] = [
  { id: "edge0", from: "root_start", to: "a", label: "受け付け" },
  { id: "edge1", from: "a", to: "b", label: "X / Y" },
  { id: "edge2", from: "b", to: "b", label: "再認証" },
  { id: "edge3", from: "b", to: "c", label: "後始末" },
  { id: "edge4", from: "c", to: "root_end", label: "" },
];
const diagram = { start: "root_start", end: "root_end", transitions };

describe("walkStates", () => {
  it("stands at the start before the first transition, with the transitions from the start to choose", () => {
    // WHEN
    const result = walkStates(diagram, []);

    // THEN
    expect(result.current).toBe("root_start");
    expect(result.last).toBeUndefined();
    expect([...result.states]).toEqual(["root_start"]);
    expect(result.options.map((option) => option.id)).toEqual(["edge0"]);
    expect(result.ended).toBe(false);
  });

  it("moves the current state along the chosen transitions, staying in a state along a transition to itself", () => {
    // WHEN
    const result = walkStates(diagram, ["edge0", "edge1", "edge2"]);

    // THEN
    expect(result.current).toBe("b");
    expect(result.last?.id).toBe("edge2");
    expect([...result.states]).toEqual(["root_start", "a", "b"]);
    expect([...result.transitions]).toEqual(["edge0", "edge1", "edge2"]);
    expect(result.options.map((option) => option.id)).toEqual(["edge2", "edge3"]);
  });

  it("ends at a state whose only transition is one without a label into the end, passing that transition and the end", () => {
    // WHEN
    const result = walkStates(diagram, ["edge0", "edge1", "edge3"]);

    // THEN
    expect(result.current).toBe("c");
    expect(result.ended).toBe(true);
    expect(result.options).toEqual([]);
    expect(result.transitions.has("edge4")).toBe(true);
    expect(result.states.has("root_end")).toBe(true);
  });

  it("throws for a transition that does not leave the current state", () => {
    // WHEN
    // THEN
    expect(() => walkStates(diagram, ["edge1"])).toThrow("no transition edge1 from root_start");
  });
});
