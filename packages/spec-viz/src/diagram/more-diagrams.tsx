import texts from "virtual:ui-texts";
import type { SitePage } from "../../site/pages.ts";
import { fill } from "../../site/ui-texts.ts";
import { Figure } from "../ui/figure.tsx";
import { Section } from "../ui/section.tsx";
import { Diagram } from "./diagram.tsx";

interface MoreDiagramsProps {
  diagrams: NonNullable<SitePage["moreDiagrams"]>;
  onOpen: (viewId: string) => void;
}

/** The module's further diagrams below its first one, each under its title. */
export function MoreDiagrams({ diagrams, onOpen }: MoreDiagramsProps) {
  return diagrams.map(({ viewId, title }) => {
    const name = fill(texts.chrome.diagram, { title });
    return (
      <Section className="more-diagram" key={viewId} heading={title} headingClassName="more-diagram-heading">
        {/* Not a diagram-card: the view transition between the pages moves the module's first diagram only. */}
        <Figure className="more-diagram-card" name={name}>
          <Diagram viewId={viewId} name={name} onOpen={onOpen} />
        </Figure>
      </Section>
    );
  });
}
