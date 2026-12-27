import { href, type Route } from "../../route/route";
import type { TreeNode } from "../operate/tree";
import { sampleTree } from "./sample";

/** One step into the bytes of a node: a layout of the model, a field of one, a record or the page directory. */
export type Step =
  | { kind: "layout"; name: string }
  | { kind: "field"; name: string }
  | { kind: "record"; name: string }
  | { kind: "directory"; name: "" };

/** Where the reader is: in the tree, in a node of it, or so many steps into the bytes of the node. */
export type Place = { node?: TreeNode; steps: Step[] };

const KINDS = ["layout", "field", "record", "directory"];

const textOf = ({ kind, name }: Step): string => (name === "" ? kind : `${kind}:${name}`);

function stepOf(text: string): Step[] {
  const [kind, name = ""] = text.split(":");
  return KINDS.includes(kind) ? [{ kind, name } as Step] : [];
}

export const pathOf = (steps: readonly Step[]): string => steps.map(textOf).join("/");

export function placeOf(route: Route): Place {
  const node = sampleTree.nodes.find(({ id }) => id === route.params.get("node"));
  const steps = (route.params.get("at") ?? "").split("/").flatMap(stepOf);
  return { node, steps: node === undefined ? [] : steps };
}

export const nodeHref = (route: Route, node?: string, steps: readonly Step[] = []): string =>
  href(route.page, { node, at: steps.length === 0 ? undefined : pathOf(steps) });
