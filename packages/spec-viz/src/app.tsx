import pages from "virtual:spec-pages";
import { type CSSProperties, useState } from "react";
import texts from "virtual:ui-texts";
import logo from "../../../assets/logo.svg";
import { pageHeldDrawings } from "../site/compare.ts";
import { cellNotes } from "../site/noted-drawings.ts";
import { pageTables } from "../site/opened-tables.ts";
import { fill } from "../site/ui-texts.ts";
import { ChosenDiagram } from "./compare/chosen-diagram.tsx";
import { PageDiagramsContext } from "./compare/page-diagrams.tsx";
import { DiagramCard } from "./diagram/diagram-card.tsx";
import { MoreDiagrams } from "./diagram/more-diagrams.tsx";
import { pageDrawings } from "./flow/group-drawings.tsx";
import { ProcessFlows } from "./flow/process-flows.tsx";
import { JoinProvider } from "./join/join-context.tsx";
import { ByteLayouts } from "./layout/byte-layouts.tsx";
import { OpenOnPageContext, requestTable } from "./layout/table-pages.ts";
import { PageHead } from "./page-head.tsx";
import { PageText } from "./page-text.tsx";
import { ReferencePages } from "./references/reference-pages.tsx";
import { RelationPage } from "./relation/relation-page.tsx";
import { InlineText } from "./relation/spec-markdown.tsx";
import { SchemeButton } from "./scheme/scheme-button.tsx";
import { Sidebar, sidebarId } from "./sidebar.tsx";
import { SupportTables } from "./support/support-tables.tsx";
import { changePage } from "./transition/zoom.ts";
import { useArrival } from "./ui/arrival.ts";
import { DrawerToggle } from "./ui/drawer.tsx";
import { PageLink, SkipLink } from "./ui/frame.tsx";
import { NavigateContext } from "./ui/navigate.ts";
import { Tooltip } from "./ui/tooltip.tsx";
import { type ChangePath, usePath } from "./use-path.ts";

const pageAt = (path: string) => pages.find((candidate) => candidate.path === path) ?? pages[0];

const relations = pages.flatMap((page) => (page.relation ? [page.relation.ends] : []));

const changePath: ChangePath = (from, to, show) => {
  const [before, after] = [pageAt(from), pageAt(to)];
  if (before && after) changePage(before, after, show);
  else show();
};

export function App() {
  const [path, navigate] = usePath(changePath);
  const [sidebarOpen, setSidebarOpen] = useState(false);
  useArrival(path);
  const page = pageAt(path);
  if (!page) return null;
  const open = (viewId: string) => {
    const target = pages.find((candidate) => candidate.viewId === viewId);
    if (target) navigate(target.path);
  };
  const openRelation = (source: string, target: string) => {
    const relation = pages.find(
      ({ relation: shown }) => shown && [source, target].every((end) => shown.ends.includes(end)),
    );
    if (relation) navigate(relation.path);
  };
  const accent = { "--accent": page.color ?? "var(--overview-accent)" } as CSSProperties;
  const name = fill(texts.chrome.diagram, { title: page.title });
  const tables = pageTables(page);
  const held = {
    held: new Set(pageHeldDrawings(page)),
    drawings: pageDrawings([...(page.mainFlow ? [page.mainFlow.group] : []), ...(page.flows ?? [])], tables),
    notes: cellNotes(page),
  };
  const relationShown = page.relation ?? page.relationShown;
  const placed = relationShown?.placed ?? [];
  const diagrams = { diagrams: page.moreDiagrams ?? [], classes: page.classes ?? [], placed, onOpen: open };
  // A class diagram the page's flows draw among their drawings is not drawn above them too.
  const amongFlows = new Set((page.flows ?? []).flatMap((group) => (group.classes ?? []).map(({ id }) => id)));
  const openOnPage = (to: string, tableId: string) => {
    requestTable(tableId);
    navigate(to);
  };
  return (
    <div className="site">
      {/* React moves a link to the document's head: the icon of the page is the logo at the repository's root. */}
      <link rel="icon" type="image/svg+xml" href={logo} />
      <SkipLink />
      <header className="site-header">
        <DrawerToggle drawer={sidebarId} open={sidebarOpen} onToggle={() => setSidebarOpen((shown) => !shown)} />
        <PageLink
          className="brand"
          path="/"
          navigate={(to) => {
            setSidebarOpen(false);
            navigate(to);
          }}
        >
          <img className="brand-mark" src={logo} alt="" width="24" height="24" />
          <span>MineSQL</span>
          <span className="brand-sub">Spec</span>
        </PageLink>
        <SchemeButton />
      </header>
      <Sidebar
        pages={pages}
        current={page}
        navigate={navigate}
        open={sidebarOpen}
        onClose={() => setSidebarOpen(false)}
      />
      <main className="page" style={accent}>
        <OpenOnPageContext value={openOnPage}>
          <NavigateContext value={navigate}>
            <PageHead page={page} navigate={navigate} />
            {page.purpose && (
              <p className="page-purpose">
                <InlineText text={page.purpose} />
              </p>
            )}
            {relationShown && (
              <RelationPage
                key={`${page.path} relation`}
                relation={relationShown}
                onOpenOverview={() => navigate("/")}
                links={page.childLinks ?? []}
                leads={page.leads ?? []}
                navigate={navigate}
              />
            )}
            {page.chooser && (
              <PageDiagramsContext value={diagrams}>
                <ChosenDiagram
                  key={`${page.path} chooser`}
                  viewId={page.viewId}
                  name={name}
                  chooser={page.chooser}
                  onOpen={open}
                  onOpenRelation={openRelation}
                  relations={relations}
                  drawings={held.drawings}
                  notes={held.notes}
                />
              </PageDiagramsContext>
            )}
            {!relationShown && !page.chooser && !page.withoutDiagram && (
              <DiagramCard
                fitted={page.elementView}
                // The overview shows nothing but its diagram.
                screen={page.path === "/"}
                viewId={page.viewId}
                name={name}
                onOpen={open}
                onOpenRelation={openRelation}
                relations={relations}
              />
            )}
            {(page.moreDiagrams || page.classes) && (
              <MoreDiagrams
                diagrams={(page.moreDiagrams ?? []).filter((diagram) => !held.held.has(diagram.viewId))}
                classes={(page.classes ?? []).filter(
                  (diagram) => !held.held.has(diagram.id) && !amongFlows.has(diagram.id),
                )}
                first={page.viewId}
                onOpen={open}
                links={page.childLinks ?? []}
                leads={page.leads ?? []}
                navigate={navigate}
              />
            )}
            {(page.flows || page.mainFlow) && (
              <JoinProvider key={`${page.path} flows`} joins={(page.flows ?? []).flatMap((group) => group.joins ?? [])}>
                <PageDiagramsContext value={diagrams}>
                  <ProcessFlows
                    groups={page.flows ?? []}
                    main={page.mainFlow}
                    tables={tables}
                    links={page.childLinks ?? []}
                    leads={page.leads ?? []}
                    navigate={navigate}
                    held={held}
                    heading={page.across ? { heading: texts.flows.across } : page.bytes ? texts.layouts : undefined}
                  />
                </PageDiagramsContext>
              </JoinProvider>
            )}
            {page.layouts && <ByteLayouts groups={page.layouts} />}
            <PageText path={page.path} />
            {page.referenceLinks && <ReferencePages links={page.referenceLinks} navigate={navigate} />}
            {page.support && (
              <SupportTables key={`${page.path} support`} support={page.support} path={page.path} navigate={navigate} />
            )}
          </NavigateContext>
        </OpenOnPageContext>
      </main>
      <Tooltip />
    </div>
  );
}
