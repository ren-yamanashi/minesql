import { Component, Suspense, type ReactNode } from "react";
import { moduleHref, moduleId, models } from "../model/model";
import { href, hrefWith, useRoute } from "../route/route";
import { navigationOf, tabsOf } from "./navigation";
import { pages } from "./pages";
import "./shell.css";

class PageBoundary extends Component<{ address: string; children: ReactNode }, { error: Error | null }> {
  state = { error: null as Error | null };

  static getDerivedStateFromError(error: Error) {
    return { error };
  }

  componentDidUpdate({ address }: { address: string }) {
    // A key of the address would make every page anew at each link
    if (this.state.error !== null && address !== this.props.address) this.setState({ error: null });
  }

  render() {
    if (this.state.error === null) return this.props.children;
    return <pre className="shell-error">{this.state.error.stack ?? this.state.error.message}</pre>;
  }
}

export function Shell() {
  const route = useRoute();
  const page = pages.find((candidate) => candidate.name === route.page) ?? pages[0];
  const tabs = tabsOf(pages, page);
  return (
    <div className="shell">
      <header className="shell-header">
        <select
          className="shell-module"
          aria-label="モジュール"
          value={moduleId}
          onChange={(event) => window.location.assign(moduleHref(event.target.value))}
        >
          {Object.entries(models).map(([id, { module }]) => (
            <option key={id} value={id}>
              {module.name}
            </option>
          ))}
        </select>
        <nav className="shell-nav">
          {navigationOf(pages, page).map(({ label, page: target, isCurrent }) => (
            <a
              key={target.name}
              className={target.isAside ? "is-aside" : undefined}
              href={href(target.name)}
              aria-current={isCurrent ? "page" : undefined}
              title={target.question}
            >
              {label}
            </a>
          ))}
        </nav>
      </header>
      {tabs.length > 0 && (
        <nav className="shell-tabs" aria-label={page?.group}>
          {tabs.map((tab) => (
            <a
              key={tab.name}
              href={href(tab.name)}
              aria-current={tab.name === page?.name ? "page" : undefined}
              title={tab.question}
            >
              {tab.title}
            </a>
          ))}
        </nav>
      )}
      <main className="shell-main">
        {page === undefined ? (
          <p>ページがありません</p>
        ) : (
          <PageBoundary key={page.name} address={hrefWith(route, {})}>
            <Suspense fallback={<p>読み込み中</p>}>
              <page.Component />
            </Suspense>
          </PageBoundary>
        )}
      </main>
    </div>
  );
}
