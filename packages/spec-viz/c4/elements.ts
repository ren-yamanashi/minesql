import { comparableName } from "../extract/labels.ts";
import type { C4Element } from "./types.ts";

export function parentOf(fqn: string): string | undefined {
  const index = fqn.lastIndexOf(".");
  return index === -1 ? undefined : fqn.slice(0, index);
}

/** Whether one of the two elements is inside the other (a relation between them is invalid in LikeC4). */
export function nested(a: string, b: string): boolean {
  return a.startsWith(`${b}.`) || b.startsWith(`${a}.`);
}

/**
 * The elements of the model. An element is identified by its parent and its name (see comparableName), so that the
 * same part drawn by two documents (`ディクショナリクライアント` in the dictionary's and in the prepare's diagram)
 * is one element.
 */
export class ElementRegistry {
  readonly elements: C4Element[] = [];
  readonly #byKey = new Map<string, C4Element>();
  readonly #fqns = new Set<string>();

  /**
   * The element of that name under the parent, added with `init` if there is none. The name is the title compared by
   * comparableName, unless `name` is given.
   */
  ensure(
    parent: string | undefined,
    preferredId: string,
    init: Omit<C4Element, "fqn">,
    name = comparableName(init.title),
  ): C4Element {
    const key = `${parent ?? ""}\u0000${name}`;
    const existing = this.#byKey.get(key);
    if (existing) return existing;
    const element = { ...init, fqn: this.#freeFqn(parent, preferredId) };
    this.elements.push(element);
    this.#byKey.set(key, element);
    this.#fqns.add(element.fqn);
    return element;
  }

  get(fqn: string): C4Element | undefined {
    return this.elements.find((element) => element.fqn === fqn);
  }

  #freeFqn(parent: string | undefined, preferredId: string): string {
    const base = identifier(preferredId);
    const prefix = parent ? `${parent}.` : "";
    let fqn = `${prefix}${base}`;
    for (let suffix = 2; this.#fqns.has(fqn); suffix += 1) fqn = `${prefix}${base}${suffix}`;
    return fqn;
  }
}

/** A LikeC4 identifier from a mermaid id: letters, digits and underscores, starting with a letter. */
function identifier(id: string): string {
  const cleaned = id.toLowerCase().replace(/[^a-z0-9_]/g, "_");
  return /^[a-z]/.test(cleaned) ? cleaned : `n${cleaned}`;
}
