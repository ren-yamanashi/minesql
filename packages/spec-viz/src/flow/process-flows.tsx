import texts from "virtual:ui-texts";
import type { PageFlowGroup } from "../../site/flows.ts";
import type { LayoutGroup } from "../../site/layouts.ts";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { FlowPlayer } from "./flow-player.tsx";

/**
 * The flowcharts and the sequence diagrams of the page's 処理の流れ, in the order the documents write them, grouped by
 * the storage engine's parts. The envelopes of the sequence diagrams open the page's byte tables.
 */
export function ProcessFlows({ groups, layouts }: { groups: PageFlowGroup[]; layouts: LayoutGroup[] }) {
  const tables = layouts.flatMap((group) => group.tables);
  return (
    <section className="flows" aria-labelledby="flows-heading">
      <div className="flows-head">
        <h2 id="flows-heading" className="flows-heading">
          {texts.flows.heading}
        </h2>
        <p className="flows-hint">{texts.flows.hint}</p>
      </div>
      {groups.map((group) => (
        <div className="flow-group" key={group.part ?? ""}>
          {group.part && <h3 className="flow-part">{group.part}</h3>}
          {[
            ...group.flows.map((flow) => ({ at: flow.at, node: <FlowPlayer key={flow.id} flow={flow} /> })),
            ...(group.sequences ?? []).map((sequence) => ({
              at: sequence.at,
              node: <SequencePlayer key={sequence.id} sequence={sequence} tables={tables} />,
            })),
          ]
            .sort((a, b) => a.at - b.at)
            .map((diagram) => diagram.node)}
        </div>
      ))}
    </section>
  );
}
