import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import type { ChildPage } from "../site/children.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { documentPages, moduleClaims } from "./page-claims.ts";

const specRoot = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
const document = "002_connection/reference/authentication_spec.md";

const coverage = (sections: CoverageTexts["sections"]): CoverageTexts => ({ finished: [], sections });

describe("moduleClaims", () => {
  it("reads the claims of the documents the page shows whose sections the coverage names as claims", () => {
    // GIVEN
    const named = coverage({
      [`${document}#論理モデルの主張とソースの対応`]: { claims: true },
      [`${document}#authentication.md より`]: { claims: true },
      "002_connection/connection_handler.md#責務": { by: ["002_connection/connection_handler.md#構成要素"] },
    });
    const pageOf = (path: string) =>
      path === "002_connection/authentication.md" ? { path: "/a", title: "認証" } : undefined;

    // WHEN
    const result = moduleClaims(specRoot, ["002_connection/connection_handler.md", document], named, pageOf, "w");

    // THEN
    expect(result.map((claims) => [claims.id, claims.groups.map((group) => group.page)])).toEqual([
      [`${document}#論理モデルの主張とソースの対応`, [{ path: "/a", title: "認証" }]],
    ]);
  });

  it("reads nothing for a page whose coverage names no claims", () => {
    // WHEN
    const result = moduleClaims(specRoot, [document], coverage({}), () => undefined, "w");

    // THEN
    expect(result).toEqual([]);
  });

  it("throws for a document without the section and a subsection it cannot read, with the line", () => {
    // GIVEN
    const named = coverage({
      "002_connection/connection_handler.md#構成要素": { claims: true },
      "008_prepare/reference/prepare_spec.md#エラーの番号": { claims: true },
    });
    const documents = ["002_connection/connection_handler.md", "008_prepare/reference/prepare_spec.md"];

    // WHEN
    const run = () => moduleClaims(specRoot, documents, named, () => undefined, "w");

    // THEN
    expect(run).toThrow(
      "w claims 002_connection/connection_handler.md: no section 論理モデルの主張とソースの対応\n" +
        "w claims 008_prepare/reference/prepare_spec.md#エラーの番号: 008_prepare/reference/prepare_spec.md:67: a table is not a bullet list of claims",
    );
  });
});

describe("documentPages", () => {
  it("gives a child page its own document and the module's page the other documents of the module", () => {
    // GIVEN
    const modules = [{ slug: "connection", entry: { name: "コネクションハンドラー" } }] as ModuleSpec[];
    const children = [
      { document: "c/authentication.md", path: "/connection/authentication", title: "認証" },
    ] as ChildPage[];
    const paths = { connection: ["c/connection_handler.md", "c/authentication.md"] };

    // WHEN
    const result = documentPages(modules, children, paths);

    // THEN
    expect(Object.fromEntries(result)).toEqual({
      "c/connection_handler.md": { path: "/connection", title: "コネクションハンドラー" },
      "c/authentication.md": { path: "/connection/authentication", title: "認証" },
    });
  });

  it("leaves a document a child page shows sections of to the module's page", () => {
    // GIVEN
    const modules = [{ slug: "connection", entry: { name: "コネクションハンドラー" } }] as ModuleSpec[];
    const children = [
      { sections: ["c/authentication.md#認証ハンドラ"], path: "/connection/auth-handler", title: "認証ハンドラ" },
    ] as ChildPage[];
    const paths = { connection: ["c/authentication.md"] };

    // WHEN
    const result = documentPages(modules, children, paths);

    // THEN
    expect(Object.fromEntries(result)).toEqual({
      "c/authentication.md": { path: "/connection", title: "コネクションハンドラー" },
    });
  });
});
