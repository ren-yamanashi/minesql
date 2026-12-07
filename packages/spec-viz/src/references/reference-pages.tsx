import texts from "virtual:ui-texts";
import type { SitePage } from "../../site/pages.ts";
import { PageLink } from "../ui/frame.tsx";
import { Section } from "../ui/section.tsx";

interface ReferencePagesProps {
  links: NonNullable<SitePage["referenceLinks"]>;
  navigate: (path: string) => void;
}

/** The links to the page's child pages of reference documents, under a heading of their own. */
export function ReferencePages({ links, navigate }: ReferencePagesProps) {
  return (
    <Section className="reference-pages" heading={texts.references.pages} headingClassName="section-heading">
      <ul>
        {links.map((link) => (
          <li className="child-link" key={link.path}>
            <PageLink path={link.path} navigate={navigate}>
              {link.title}
            </PageLink>
          </li>
        ))}
      </ul>
    </Section>
  );
}
