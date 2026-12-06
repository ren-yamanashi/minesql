import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import type { SitePage } from "../site/pages.ts";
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

export function Sidebar({ pages, current, navigate, open, onClose }: SidebarProps) {
  const [overview, ...modules] = pages;
  const link = (page: SitePage) => (
    <li key={page.path}>
      <PageLink
        path={page.path}
        navigate={(path) => {
          onClose();
          navigate(path);
        }}
        className="nav-link"
        current={page.path === current.path}
        style={page.color ? ({ "--dot": page.color } as CSSProperties) : undefined}
      >
        {page.color && <Decor className="nav-dot" />}
        {page.title}
      </PageLink>
    </li>
  );
  return (
    <>
      <Nav id={sidebarId} className="sidebar" open={open}>
        {overview && <ul className="nav-group">{link(overview)}</ul>}
        <div className="nav-group">
          <h2 className="nav-heading">{texts.chrome.modules}</h2>
          <ul className="nav-list">{modules.map(link)}</ul>
        </div>
      </Nav>
      {open && <DrawerBackdrop onClose={onClose} />}
    </>
  );
}
