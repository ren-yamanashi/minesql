import texts from "virtual:ui-texts";
import type { MainFlow, PageFlowGroup } from "../../site/flows.ts";
import type { LayoutGroup, LayoutTable } from "../../site/layouts.ts";
import { SequencePlayer } from "../sequence/sequence-player.tsx";
import { StatePlayer } from "../state/state-player.tsx";
import { Section } from "../ui/section.tsx";
import { FlowPlayer } from "./flow-player.tsx";

interface ProcessFlowsProps {
  groups: PageFlowGroup[];
  /** The diagram drawn first under its heading, before `groups` under the heading of the others. */
  main?: MainFlow | undefined;
  layouts: LayoutGroup[];
}

/**
 * The flowcharts and the sequence diagrams of the page's 処理の流れ, and the state diagrams of its documents, in the
 * order the documents write them, grouped by the storage engine's parts. The envelopes of the sequence diagrams open
 * the page's byte tables.
 */
export function ProcessFlows({ groups, main, layouts }: ProcessFlowsProps) {
  const tables = layouts.flatMap((group) => group.tables);
  return (
    <Section className="flows" heading={texts.flows.heading} hint={texts.flows.hint}>
      {main ? (
        <>
          <Section className="flow-stage flow-stage-main" heading={main.heading} headingClassName="flow-stage-heading">
            <Group group={main.group} tables={tables} />
          </Section>
          {groups.length > 0 && (
            <Section className="flow-stage" heading={main.restHeading} headingClassName="flow-stage-heading">
              {groups.map((group) => (
                <Group key={group.part ?? ""} group={group} tables={tables} />
              ))}
            </Section>
          )}
        </>
      ) : (
        groups.map((group) => <Group key={group.part ?? ""} group={group} tables={tables} />)
      )}
    </Section>
  );
}

function Group({ group, tables }: { group: PageFlowGroup; tables: LayoutTable[] }) {
  const diagrams = [
    ...group.flows.map((flow) => ({ at: flow.at, node: <FlowPlayer key={flow.id} flow={flow} /> })),
    ...(group.sequences ?? []).map((sequence) => ({
      at: sequence.at,
      node: <SequencePlayer key={sequence.id} sequence={sequence} tables={tables} />,
    })),
    ...(group.states ?? []).map((diagram) => ({
      at: diagram.at,
      node: <StatePlayer key={diagram.id} diagram={diagram} />,
    })),
  ]
    .sort((a, b) => a.at - b.at)
    .map((diagram) => diagram.node);
  return group.part ? (
    <Section className="flow-group" heading={group.part} headingClassName="flow-part">
      {diagrams}
    </Section>
  ) : (
    <div className="flow-group">{diagrams}</div>
  );
}
