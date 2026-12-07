import texts from "virtual:ui-texts";
import { markCounts, type PageSupport, type SupportSection } from "../../site/support.ts";
import { fill } from "../../site/ui-texts.ts";
import { PageLink } from "../ui/frame.tsx";
import { Section } from "../ui/section.tsx";
import { SupportOthers, SupportRows } from "./support-rows.tsx";

interface SupportTablesProps {
  support: PageSupport;
  /** The path of the page shown: the page of support shows every module's table, a module's page its own. */
  path: string;
  navigate: (path: string) => void;
}

/**
 * The tables of support of MySQL's features: on the page of support, each module's under the module's name linked to
 * its page; at the end of a module's page, its own under the title of the page of support, with a link to that page.
 * Each heading tells how many rows have each mark.
 */
export function SupportTables({ support, path, navigate }: SupportTablesProps) {
  const guide = (
    <>
      <p className="support-hint">{texts.support.legend}</p>
      <p className="support-hint">{texts.support.hint}</p>
    </>
  );
  if (path === support.path) {
    return (
      <div className="support">
        {guide}
        {support.sections.map((section) => (
          <Section
            key={section.path}
            className="support-section"
            heading={
              <>
                <PageLink path={section.path} navigate={navigate}>
                  {section.title}
                </PageLink>
                <Counts section={section} />
              </>
            }
            headingClassName="support-heading"
          >
            <SectionBody section={section} othersHeading={support.othersHeading} />
          </Section>
        ))}
      </div>
    );
  }
  return support.sections.map((section) => (
    <Section
      key={section.path}
      className="support support-section"
      heading={
        <>
          {support.title}
          <Counts section={section} />
        </>
      }
      headingClassName="support-heading"
    >
      {guide}
      <p className="child-link">
        <PageLink path={support.path} navigate={navigate}>
          {fill(texts.chrome.child, { title: support.title })}
        </PageLink>
      </p>
      <SectionBody section={section} othersHeading={support.othersHeading} />
    </Section>
  ));
}

function Counts({ section }: { section: SupportSection }) {
  return <span className="support-counts">{fill(texts.support.counts, markCounts(section.rows))}</span>;
}

function SectionBody({ section, othersHeading }: { section: SupportSection; othersHeading: string }) {
  return (
    <>
      <SupportRows rows={section.rows} />
      {section.others.length > 0 && (
        <Section className="support-others-section" heading={othersHeading} headingClassName="support-others-heading">
          <SupportOthers items={section.others} />
        </Section>
      )}
    </>
  );
}
