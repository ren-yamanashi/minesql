import { Component, Suspense, type ReactNode } from "react";
import { btreeModel } from "../model/model";
import { href, useRoute } from "../route/route";
import { pages } from "./pages";
import "./shell.css";

class PageBoundary extends Component<{ children: ReactNode }, { error: Error | null }> {
  state = { error: null as Error | null };

  static getDerivedStateFromError(error: Error) {
    return { error };
  }

  render() {
    if (this.state.error === null) return this.props.children;
    return <pre className="shell-error">{this.state.error.stack ?? this.state.error.message}</pre>;
  }
}

export function Shell() {
  const route = useRoute();
  const page = pages.find((candidate) => candidate.name === route.page) ?? pages[0];
  return (
    <div className="shell">
      <header className="shell-header">
        <span className="shell-module">{btreeModel.module.name}</span>
        <nav className="shell-nav">
          {pages
            .filter(({ order }) => order !== undefined)
            .map((candidate) => (
              <a
                key={candidate.name}
                href={href(candidate.name)}
                aria-current={candidate === page ? "page" : undefined}
                title={candidate.question}
              >
                {candidate.title}
              </a>
            ))}
        </nav>
      </header>
      <main className="shell-main">
        {page === undefined ? (
          <p>ページがありません</p>
        ) : (
          <PageBoundary key={page.name}>
            <Suspense fallback={<p>読み込み中</p>}>
              <page.Component />
            </Suspense>
          </PageBoundary>
        )}
      </main>
    </div>
  );
}
