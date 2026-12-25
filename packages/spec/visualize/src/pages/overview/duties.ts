import { backLinks } from "./item/back-links";
import { refsOfLinks, type ItemRef } from "./item/item-ref";
import { quantityText, reasonName, sourceText } from "./item/item-text";
import type { Items, Ref, Responsibility } from "./item/items";

/** Another module that the model names as the one a responsibility belongs to. */
export type Owner = { name: string; target: string };

export type Duty = {
  id: string;
  name: string;
  /** Absent when the specification gives the responsibility no name, and the text is its name. */
  text?: string;
  on?: string;
  cases: { when: string; results: string[] }[];
  quantities: string[];
  reasons: { name: string; text: string }[];
  owners: Owner[];
  records: string[];
  refs: ItemRef[];
  source: string;
};

export type Duties = { does: Duty[]; others: Duty[]; none: Duty[] };

function ownerOf(items: Items, { target }: Ref): Owner {
  const element = Object.values(items.elements).find((candidate) =>
    candidate.refs?.some((ref) => ref.kind === "module" && ref.target === target),
  );
  return { name: element?.name ?? target, target };
}

/** The items the responsibility names, then those that name it and are not among the former. */
function refsOf(items: Items, id: string, item: Responsibility): ItemRef[] {
  const named = refsOfLinks(items, item.links);
  const naming = backLinks(items, `responsibilities.${id}`);
  return [...named, ...naming.filter((ref) => !named.some((own) => own.kind === ref.kind && own.id === ref.id))];
}

function dutyOf(items: Items, id: string, item: Responsibility): Duty {
  const refs = item.refs ?? [];
  return {
    id,
    name: item.name ?? item.text,
    text: item.name === undefined ? undefined : item.text,
    on: item.on,
    cases: (item.cases ?? []).map(({ when, then }) => ({ when, results: [then].flat() })),
    quantities: (item.quantities ?? []).map(quantityText),
    reasons: (item.reasons ?? []).map((reason) => ({ name: reasonName(reason), text: reason.text })),
    owners: refs.filter((ref) => ref.kind === "module").map((ref) => ownerOf(items, ref)),
    records: refs.filter((ref) => ref.kind === "sdr").map((ref) => ref.target),
    refs: refsOf(items, id, item),
    source: sourceText(item.source),
  };
}

/** The responsibilities the module has, those another module has, and those the model names no module for. */
export function dutiesOf(items: Items): Duties {
  const entries = Object.entries(items.responsibilities);
  const pick = (does: boolean) =>
    entries.filter(([, item]) => item.does === does).map(([id, item]) => dutyOf(items, id, item));
  const not = pick(false);
  return {
    does: pick(true),
    others: not.filter((duty) => duty.owners.length > 0),
    none: not.filter((duty) => duty.owners.length === 0),
  };
}
