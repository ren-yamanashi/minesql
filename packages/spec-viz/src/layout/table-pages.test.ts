import { describe, expect, it } from "vite-plus/test";
import { requestTable, takeRequestedTable } from "./table-pages.ts";

describe("takeRequestedTable", () => {
  it("returns the table asked for once and then nothing", () => {
    // GIVEN
    requestTable("011_storage/002_page/tablespace_page.md#6");

    // WHEN
    const first = takeRequestedTable();
    const second = takeRequestedTable();

    // THEN
    expect(first).toBe("011_storage/002_page/tablespace_page.md#6");
    expect(second).toBeUndefined();
  });

  it("returns the table asked for last", () => {
    // GIVEN
    requestTable("011_storage/002_page/tablespace_page.md#4");
    requestTable("011_storage/002_page/tablespace_page.md#7");

    // WHEN
    const taken = takeRequestedTable();

    // THEN
    expect(taken).toBe("011_storage/002_page/tablespace_page.md#7");
  });

  it("keeps the table asked for when the caller does not draw it, for the caller that does", () => {
    // GIVEN
    requestTable("connection/credentials.md");

    // WHEN
    const other = takeRequestedTable((id) => id === "a.md#1");
    const own = takeRequestedTable((id) => id === "connection/credentials.md");
    const again = takeRequestedTable();

    // THEN
    expect([other, own, again]).toEqual([undefined, "connection/credentials.md", undefined]);
  });
});
