import type { PageFlowGroup } from "../../site/flows.ts";
import { FlowPlayer } from "./flow-player.tsx";

/** The flowcharts of the page's 処理の流れ, grouped by the storage engine's parts. */
export function ProcessFlows({ groups }: { groups: PageFlowGroup[] }) {
  return (
    <section className="flows" aria-labelledby="flows-heading">
      <div className="flows-head">
        <h2 id="flows-heading" className="flows-heading">
          処理の流れ
        </h2>
        <p className="flows-hint">再生すると手順が順に光ります。分かれ道では、進む先のボタンを選びます</p>
      </div>
      {groups.map((group) => (
        <div className="flow-group" key={group.part ?? ""}>
          {group.part && <h3 className="flow-part">{group.part}</h3>}
          {group.flows.map((flow) => (
            <FlowPlayer key={flow.id} flow={flow} />
          ))}
        </div>
      ))}
    </section>
  );
}
