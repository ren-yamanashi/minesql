import type { Form } from "./model";

export type FormInfo = { form: Form; name: string; mark: string; question: string };

/** How the page names each form of rule, in the order the page shows them. */
export const forms: readonly FormInfo[] = [
  { form: "invariant", name: "不変条件", mark: "常", question: "常に何が成り立つか" },
  { form: "reaction", name: "反応", mark: "反", question: "いつ何が起きるか" },
  { form: "ordered-trial", name: "上から順に試す", mark: "順", question: "どの順で試し、どれを採るか" },
  { form: "decision-table", name: "判定表", mark: "判", question: "条件の組でどうなるか" },
  { form: "formula", name: "式", mark: "式", question: "値がどう決まるか" },
  { form: "lookup", name: "対応表", mark: "対", question: "どの値に何が対応するか" },
];

export function formInfo(form: string): FormInfo {
  const found = forms.find((info) => info.form === form);
  if (found === undefined) throw new Error(`unknown form: ${form}`);
  return found;
}
