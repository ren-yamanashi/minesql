import texts from "virtual:ui-texts";
import type { PageClassDiagram } from "../../site/models.ts";
import type { PageLead, SitePage } from "../../site/pages.ts";
import { fill } from "../../site/ui-texts.ts";
import { Notes } from "../flow/process-flows.tsx";
import { ClassDiagram } from "../relation/class-diagram.tsx";
import { drawingAnchor } from "../ui/arrival.ts";
import { Figure } from "../ui/figure.tsx";
import { PageLink } from "../ui/frame.tsx";
import { LeadLinks } from "../ui/lead-links.tsx";
import { Section } from "../ui/section.tsx";
import { Diagram } from "./diagram.tsx";

type ChildLinks = NonNullable<SitePage["childLinks"]>;

interface MoreDiagramsProps {
  diagrams: NonNullable<SitePage["moreDiagrams"]>;
  /** The class diagrams, each drawn right after the diagram it follows (`after`). */
  classes: PageClassDiagram[];
  /** The view of the module's first diagram, drawn above these. */
  first: string;
  onOpen: (viewId: string) => void;
  /** The page's child pages, each linked to after the drawing `after`: those after a class diagram stand below it. */
  links: ChildLinks;
  /** The links to other pages and to their drawings, each after the drawing `after`, after the links to child pages. */
  leads: PageLead[];
  navigate: (path: string) => void;
}

/**
 * The class diagrams that follow the module's first diagram, then the module's further diagrams, each under its title
 * with its notes below it and followed by its class diagrams.
 */
export function MoreDiagrams({ diagrams, classes, first, onOpen, links, leads, navigate }: MoreDiagramsProps) {
  const after = (viewId: string) =>
    classes
      .filter((diagram) => diagram.after === viewId)
      .map((diagram) => (
        <Classes
          key={diagram.id}
          diagram={diagram}
          links={links.filter((link) => link.after === diagram.id)}
          leads={leads.filter((lead) => lead.after === diagram.id)}
          navigate={navigate}
        />
      ));
  return [
    ...after(first),
    ...diagrams.flatMap(({ viewId, title, notes }) => {
      const name = fill(texts.chrome.diagram, { title });
      return [
        <Section className="more-diagram" key={viewId} heading={title} headingClassName="more-diagram-heading">
          {/* Not a diagram-card: the view transition between the pages moves the module's first diagram only. */}
          <Figure className="more-diagram-card" name={name}>
            <Diagram viewId={viewId} name={name} onOpen={onOpen} />
          </Figure>
          {notes && <Notes notes={notes} className="flow-notes" />}
        </Section>,
        ...after(viewId),
      ];
    }),
  ];
}

interface ClassesProps {
  diagram: PageClassDiagram;
  /** The child pages linked to after the class diagram. */
  links: ChildLinks;
  /** The other pages linked to after the class diagram. */
  leads: PageLead[];
  navigate: (path: string) => void;
}

function Classes({ diagram, links, leads, navigate }: ClassesProps) {
  return (
    <Section
      className="more-diagram"
      id={drawingAnchor(diagram.id)}
      heading={diagram.title}
      headingClassName="more-diagram-heading"
    >
      <ClassDiagram
        diagram={{ id: diagram.id, title: "", source: diagram.source }}
        name={fill(texts.figure.classDiagram, { title: diagram.title })}
        classes={diagram.classes}
      />
      {diagram.notes && <Notes notes={diagram.notes} className="flow-notes" />}
      {links.map((link) => (
        <p className="child-link" key={link.path}>
          <PageLink path={link.path} navigate={navigate}>
            {fill(texts.chrome.child, { title: link.title })}
          </PageLink>
        </p>
      ))}
      <LeadLinks leads={leads} navigate={navigate} />
    </Section>
  );
}
