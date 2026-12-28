/** A step of a flow of the model. An action says `text` and goes on by `next`, a decision asks `question` and goes on by `yes` and `no`. */
export type Step = {
  kind: "action" | "decision";
  text?: string;
  question?: string;
  next?: string;
  yes?: string;
  no?: string;
};

export type Flow = { steps: Record<string, Step> };

export type Shape = "box" | "diamond";

/** A step as the chart draws it, by the id that the flow gives it. */
export type Node = { id: string; shape: Shape; text: string };

/** `way` is the field of the step at `from` that names `to`. */
export type Arrow = { id: string; from: string; to: string; way: Way; label?: string };

export type Chart = { nodes: Node[]; arrows: Arrow[] };

const LABELS = { next: undefined, yes: "はい", no: "いいえ" };

type Way = keyof typeof LABELS;

const WAYS = Object.keys(LABELS) as Way[];

/** The flowchart of a flow: a box for each action, a diamond for each decision, and an arrow for each way on from a step. */
export function chartOf({ steps }: Flow): Chart {
  const all = Object.entries(steps);
  return {
    nodes: all.map(([id, step]) => ({
      id,
      shape: step.kind === "decision" ? "diamond" : "box",
      text: step.question ?? step.text ?? id,
    })),
    arrows: all.flatMap(([from, step]) =>
      WAYS.flatMap((way) => {
        const to = step[way];
        return to === undefined ? [] : [{ id: `${from} ${way}`, from, to, way, label: LABELS[way] }];
      }),
    ),
  };
}
