import { createContext, type ReactNode, useContext, useId } from "react";

// The level of the heading of the section the content is in: 1 for the page's title.
const Level = createContext(1);

type HeadingTag = "h1" | "h2" | "h3" | "h4" | "h5" | "h6";

/** A heading one level below the heading of the section it is in. */
export function Heading({ className, id, children }: { className?: string; id?: string; children: ReactNode }) {
  const Tag = `h${Math.min(useContext(Level) + 1, 6)}` as HeadingTag;
  return (
    <Tag id={id} className={className}>
      {children}
    </Tag>
  );
}

interface SectionProps {
  className?: string;
  /** The id of the section, for a link to it. */
  id?: string | undefined;
  heading: ReactNode;
  /** The class of the heading; `section-heading` when the section has a hint. */
  headingClassName?: string;
  /** A line beside the heading that tells how to use the section. */
  hint?: ReactNode;
  children: ReactNode;
}

/** A part of the page under its heading, a level below the section it is in. */
export function Section({ className, id, heading, headingClassName, hint, children }: SectionProps) {
  const headingId = useId();
  const level = useContext(Level);
  const title = (
    <Heading id={headingId} className={headingClassName ?? (hint === undefined ? undefined : "section-heading")}>
      {heading}
    </Heading>
  );
  return (
    <section className={className} id={id} aria-labelledby={headingId}>
      {hint === undefined ? (
        title
      ) : (
        <div className="section-head">
          {title}
          <p className="section-hint">{hint}</p>
        </div>
      )}
      <Level.Provider value={level + 1}>{children}</Level.Provider>
    </section>
  );
}
