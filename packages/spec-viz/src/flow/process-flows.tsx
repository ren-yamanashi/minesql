import texts from "virtual:ui-texts";
import type { MainFlow, PageFlowGroup } from "../../site/flows.ts";
import type { LayoutGroup, LayoutTable } from "../../site/layouts.ts";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { FlowPlayer } from "./flow-player.tsx";

interface ProcessFlowsProps {
  groups: PageFlowGroup[];
  /** The diagram drawn first under its heading, before `groups` under the heading of the others. */
  main?: MainFlow | undefined;
  layouts: LayoutGroup[];
}

/**
 * The flowcharts and the sequence diagrams of the page's 処理の流れ, in the order the documents write them, grouped by
 * the storage engine's parts. The envelopes of the sequence diagrams open the page's byte tables.
 */
export function ProcessFlows({ groups, main, layouts }: ProcessFlowsProps) {
  const tables = layouts.flatMap((group) => group.tables);
  return (
    <section className="flows" aria-labelledby="flows-heading">
      <div className="flows-head">
        <h2 id="flows-heading" className="flows-heading">
          {texts.flows.heading}
        </h2>
        <p className="flows-hint">{texts.flows.hint}</p>
      </div>
      {main ? (
        <>
          <div className="flow-stage flow-stage-main">
            <h3 className="flow-stage-heading">{main.heading}</h3>
            <Group group={main.group} tables={tables} level="h4" />
          </div>
          {groups.length > 0 && (
            <div className="flow-stage">
              <h3 className="flow-stage-heading">{main.restHeading}</h3>
              {groups.map((group) => (
                <Group key={group.part ?? ""} group={group} tables={tables} level="h4" />
              ))}
            </div>
          )}
        </>
      ) : (
        groups.map((group) => <Group key={group.part ?? ""} group={group} tables={tables} level="h3" />)
      )}
    </section>
  );
}

function Group({ group, tables, level }: { group: PageFlowGroup; tables: LayoutTable[]; level: "h3" | "h4" }) {
  const Heading = level;
  return (
    <div className="flow-group">
      {group.part && <Heading className="flow-part">{group.part}</Heading>}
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
  );
}
