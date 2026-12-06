import { type CSSProperties, type ReactNode, useEffect, useRef } from "react";
import texts from "virtual:ui-texts";
import { fill } from "../../site/ui-texts.ts";
import { pageUrl } from "../use-path.ts";

const titleId = "page-title";

/** The first stop of the keyboard: a link past the header and the sidebar to the page's title, shown while it has the focus. */
export function SkipLink() {
  return (
    <a className="skip-link" href={`#${titleId}`} lang="en">
      {texts.chrome.skip}
    </a>
  );
}

interface NavProps {
  id?: string;
  className?: string;
  /** Shown over the page, where the screen is too narrow to show it beside the page (see Drawer). */
  open?: boolean;
  children: ReactNode;
}

/** The list of the site's pages. */
export function Nav({ id, className, open = false, children }: NavProps) {
  return (
    <nav id={id} className={className} aria-label={texts.chrome.pages} data-open={open || undefined}>
      {children}
    </nav>
  );
}

/**
 * The page's title. It names the browser's tab, and takes the focus when the page changes, so that the keyboard goes
 * on from the new page's top and a screen reader reads the new page's name.
 */
export function PageTitle({ className, title, children }: { className?: string; title: string; children: ReactNode }) {
  const heading = useRef<HTMLHeadingElement>(null);
  const shown = useRef(title);
  useEffect(() => {
    document.title = fill(texts.chrome.title, { page: title });
    if (shown.current === title) return;
    shown.current = title;
    heading.current?.focus({ preventScroll: true });
  }, [title]);
  return (
    <h1 id={titleId} className={className} ref={heading} tabIndex={-1}>
      {children}
    </h1>
  );
}

interface PageLinkProps {
  path: string;
  navigate: (path: string) => void;
  className?: string;
  style?: CSSProperties;
  /** The link to the page shown. */
  current?: boolean;
  children: ReactNode;
}

/** A link to a page of the site, which changes the page in place. */
export function PageLink({ path, navigate, className, style, current = false, children }: PageLinkProps) {
  return (
    <a
      href={pageUrl(path)}
      className={className}
      style={style}
      aria-current={current ? "page" : undefined}
      onClick={(event) => {
        event.preventDefault();
        navigate(path);
      }}
    >
      {children}
    </a>
  );
}
