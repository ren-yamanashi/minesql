import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import { ancestorPages, type SitePage } from "../site/pages.ts";
import { Decor } from "./ui/decor.tsx";
import { DrawerBackdrop } from "./ui/drawer.tsx";
import { Nav, PageLink } from "./ui/frame.tsx";

/** The id of the sidebar, which the button that opens it names. */
export const sidebarId = "sidebar";

interface SidebarProps {
  pages: SitePage[];
  current: SitePage;
  navigate: (path: string) => void;
  /** Whether the sidebar is shown over the page; below the wide range only, where it is hidden otherwise. */
  open: boolean;
  onClose: () => void;
}

/**
 * The pages of the site: the overview, then the modules, then the pages of the documents across the specification. The
 * child pages of the page shown and of the pages above it are listed nested under each of those pages.
 */
export function Sidebar({ pages, current, navigate, open, onClose }: SidebarProps) {
  const [overview, ...rest] = pages;
  const modules = rest.filter((page) => page.parent === undefined && !page.across);
  const across = rest.filter((page) => page.parent === undefined && page.across);
  const above = new Set(ancestorPages(pages, current).map((page) => page.path));
  const link = (page: SitePage) => {
    const opened = page.path === current.path || above.has(page.path);
    const children = opened ? rest.filter((child) => child.parent === page.path) : [];
    const top = page.parent === undefined;
    return (
      <li key={page.path}>
        <PageLink
          path={page.path}
          navigate={(path) => {
            onClose();
            navigate(path);
          }}
          // The pages above the page shown are told apart as well.
          className={above.has(page.path) ? "nav-link nav-link-holds" : "nav-link"}
          current={page.path === current.path}
          style={page.color && top ? ({ "--dot": page.color } as CSSProperties) : undefined}
        >
          {page.color && top && <Decor className="nav-dot" />}
          {page.title}
        </PageLink>
        {children.length > 0 && <ul className="nav-list nav-children">{children.map(link)}</ul>}
      </li>
    );
  };
  return (
    <>
      <Nav id={sidebarId} className="sidebar" open={open}>
        {overview && <ul className="nav-group">{link(overview)}</ul>}
        <div className="nav-group">
          <h2 className="nav-heading">{texts.chrome.modules}</h2>
          <ul className="nav-list">{modules.map(link)}</ul>
        </div>
        {across.length > 0 && (
          <div className="nav-group">
            <h2 className="nav-heading">{texts.chrome.across}</h2>
            <ul className="nav-list">{across.map(link)}</ul>
          </div>
        )}
      </Nav>
      {open && <DrawerBackdrop onClose={onClose} />}
    </>
  );
}
