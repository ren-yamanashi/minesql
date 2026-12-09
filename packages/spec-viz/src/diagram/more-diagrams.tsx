import texts from "virtual:ui-texts";
import type { PageClassDiagram } from "../../site/models.ts";
import type { SitePage } from "../../site/pages.ts";
import { fill } from "../../site/ui-texts.ts";
import { Notes } from "../flow/process-flows.tsx";
import { ClassDiagram } from "../relation/class-diagram.tsx";
import { Figure } from "../ui/figure.tsx";
import { Section } from "../ui/section.tsx";
import { Diagram } from "./diagram.tsx";

interface MoreDiagramsProps {
  diagrams: NonNullable<SitePage["moreDiagrams"]>;
  /** The class diagrams, each drawn right after the diagram it follows (`after`). */
  classes: PageClassDiagram[];
  /** The view of the module's first diagram, drawn above these. */
  first: string;
  onOpen: (viewId: string) => void;
}

/**
 * The class diagrams that follow the module's first diagram, then the module's further diagrams, each under its title
 * and followed by its class diagrams.
 */
export function MoreDiagrams({ diagrams, classes, first, onOpen }: MoreDiagramsProps) {
  const after = (viewId: string) =>
    classes
      .filter((diagram) => diagram.after === viewId)
      .map((diagram) => <Classes key={diagram.id} diagram={diagram} />);
  return [
    ...after(first),
    ...diagrams.flatMap(({ viewId, title }) => {
      const name = fill(texts.chrome.diagram, { title });
      return [
        <Section className="more-diagram" key={viewId} heading={title} headingClassName="more-diagram-heading">
          {/* Not a diagram-card: the view transition between the pages moves the module's first diagram only. */}
          <Figure className="more-diagram-card" name={name}>
            <Diagram viewId={viewId} name={name} onOpen={onOpen} />
          </Figure>
        </Section>,
        ...after(viewId),
      ];
    }),
  ];
}

function Classes({ diagram }: { diagram: PageClassDiagram }) {
  return (
    <Section className="more-diagram" heading={diagram.title} headingClassName="more-diagram-heading">
      <ClassDiagram
        diagram={{ id: diagram.id, title: "", source: diagram.source }}
        name={fill(texts.figure.classDiagram, { title: diagram.title })}
        classes={diagram.classes}
      />
      {diagram.notes && <Notes notes={diagram.notes} className="flow-notes" />}
    </Section>
  );
}
