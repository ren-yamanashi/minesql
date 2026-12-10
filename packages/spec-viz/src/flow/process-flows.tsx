import { Fragment, useContext, useState } from "react";
import texts from "virtual:ui-texts";
import type { MainFlow, PageFlowGroup, PageNote } from "../../site/flows.ts";
import type { LayoutTable } from "../../site/layouts.ts";
import { noteRuns } from "../../site/note-tree.ts";
import type { PageLead, SitePage } from "../../site/pages.ts";
import { fill } from "../../site/ui-texts.ts";
import { PageDiagramsContext } from "../compare/page-diagrams.tsx";
import { PageBandsContext } from "../layout/table-pages.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { drawingAnchor } from "../ui/arrival.ts";
import { PageLink } from "../ui/frame.tsx";
import { LeadLinks } from "../ui/lead-links.tsx";
import { Section } from "../ui/section.tsx";
import { groupDrawings, type HeldDrawings } from "./group-drawings.tsx";

type ChildLink = NonNullable<SitePage["childLinks"]>[number];

interface ProcessFlowsProps {
  groups: PageFlowGroup[];
  /** The diagram drawn first under its heading, before `groups` under the heading of the others. */
  main?: MainFlow | undefined;
  /** The page's byte tables, those drawn as bands among its diagrams included (see site/opened-tables.ts). */
  tables: LayoutTable[];
  /** The module's child pages, each linked to after the drawing `after`. */
  links: ChildLink[];
  /** The links to other pages and to their drawings, each after the drawing `after`, after the links to child pages. */
  leads: PageLead[];
  navigate: (path: string) => void;
  /** The page's drawings, and those a cell of a section laid side by side holds. */
  held: HeldDrawings;
  /** The heading of the drawings and its hint, in place of those of the flows; no hint when `hint` is left out. */
  heading?: { heading: string; hint?: string } | undefined;
}

/**
 * The flowcharts and the sequence diagrams of the page's 処理の流れ, and the state diagrams, the tables the reader picks
 * a row of, the interval diagrams of its documents and the drawings of models/ (see group-drawings.tsx), in the order
 * the documents write them, each followed by the items of the specification noted below it and the links to the child
 * pages and the other pages it leads to, grouped by the storage engine's parts. The scenarios of models/ are played in
 * the same order. The envelopes of the sequence diagrams open the page's byte tables, and the fields of a band drawn
 * among the drawings the other bands drawn among them.
 */
export function ProcessFlows({ groups, main, tables, links, leads, navigate, held, heading }: ProcessFlowsProps) {
  const shared = { tables, links, leads, navigate, held };
  const head = heading ?? texts.flows;
  const [bands] = useState(() => new Map<string, HTMLElement>());
  return (
    <PageBandsContext value={bands}>
      <Section className="flows" heading={head.heading} headingClassName="section-heading" hint={head.hint}>
        {main ? (
          <>
            <Section
              className="flow-stage flow-stage-main"
              heading={main.heading}
              headingClassName="flow-stage-heading"
            >
              <Group group={main.group} {...shared} />
            </Section>
            {groups.length > 0 && (
              <Section className="flow-stage" heading={main.restHeading} headingClassName="flow-stage-heading">
                {groups.map((group) => (
                  <Group key={group.part ?? ""} group={group} {...shared} />
                ))}
              </Section>
            )}
          </>
        ) : (
          groups.map((group) => <Group key={group.part ?? ""} group={group} {...shared} />)
        )}
      </Section>
    </PageBandsContext>
  );
}

interface GroupProps {
  group: PageFlowGroup;
  tables: LayoutTable[];
  links: ChildLink[];
  leads: PageLead[];
  navigate: (path: string) => void;
  held: HeldDrawings;
}

function Group({ group, tables, links, leads, navigate, held }: GroupProps) {
  const { classes } = useContext(PageDiagramsContext);
  // The notes below a class diagram of models/ the group draws are those of the page's class diagram.
  const placed = new Set((group.classes ?? []).map(({ id }) => id));
  const diagrams = groupDrawings(group, tables, held).map(({ id, node }) => {
    const notes = placed.has(id) ? classes.find((one) => one.id === id)?.notes : group.notes?.[id];
    return (
      <Fragment key={id}>
        <div id={drawingAnchor(id)}>{node}</div>
        {notes && <Notes notes={notes} className="flow-notes" />}
        {links
          .filter((link) => link.after === id)
          .map((link) => (
            <p className="child-link" key={link.path}>
              <PageLink path={link.path} navigate={navigate}>
                {fill(texts.chrome.child, { title: link.title })}
              </PageLink>
            </p>
          ))}
        <LeadLinks leads={leads.filter((lead) => lead.after === id)} navigate={navigate} />
      </Fragment>
    );
  });
  return group.part ? (
    <Section className="flow-group" heading={group.part} headingClassName="flow-part">
      {diagrams}
    </Section>
  ) : (
    <div className="flow-group">{diagrams}</div>
  );
}

/**
 * The items of the specification noted below a drawing, each with the items nested in it, and the headings among them,
 * each above the items after it.
 */
export function Notes({ notes, className }: { notes: PageNote[]; className?: string }) {
  if (notes.some((note) => note.heading)) {
    return noteRuns(notes).map((run, index) => (
      <Fragment key={index}>
        {run.heading !== undefined && (
          <p className="note-heading">
            <InlineText text={run.heading} />
          </p>
        )}
        {run.notes.length > 0 && <Notes notes={run.notes} className={className} />}
      </Fragment>
    ));
  }
  return (
    <ul className={className}>
      {notes.map((note) => (
        <li key={note.text}>
          <InlineText text={note.text} />
          {note.children.length > 0 && <Notes notes={note.children} />}
        </li>
      ))}
    </ul>
  );
}
