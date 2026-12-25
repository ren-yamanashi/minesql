import { flowHref } from "../../../item/item-href";
import { model } from "../types";

export function FlowCard({ flow: id, withFocus = false }: { flow: string; withFocus?: boolean }) {
  const { name, of, steps } = model.flows[id];
  const all = Object.values(steps);
  const decisions = all.filter((step) => step.kind === "decision").length;
  return (
    <a className="flows-card" href={flowHref(id)}>
      {withFocus && <span className="flows-card-focus">{model.elements[of].name}</span>}
      <span className="flows-card-name">{name}</span>
      <span className="flows-muted">
        {all.length} 段{decisions > 0 && `、分岐 ${decisions}`}
      </span>
    </a>
  );
}
