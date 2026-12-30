/**
 * Rules of the model, by their ids. Without a title, the group is the only one of its layout.
 * `layouts` are the ones without a band, which the group says in words.
 */
export type RuleGroup = { title?: string; layouts?: string[]; rules: { id: string; part?: string }[] };

const all = (...ids: string[]): RuleGroup["rules"] => ids.map((id) => ({ id }));

/** What a reader of each layout needs beside its fields. */
export const ruleGroups: Record<string, RuleGroup[] | undefined> = {
  "file-header": [{ rules: all("file-lsn-range", "file-size") }],
  "file-header-block-0": [{ rules: all("no-disabled-flags") }],
  "log-block": [{ rules: all("no-length-top-bit", "checksum-disabled", "checksum-config") }],
  "record-head": [
    // The rule of the values of 64 bits calls the table of the types the one below
    {
      title: "値の書き方",
      rules: all(
        "record-positions",
        "compressed-integer",
        "integer-64-forms",
        "integer-64-high-compressed",
        "integer-64-separated",
      ),
    },
    { title: "型ごとの中身", rules: all("type-groups", "record-types", "dynamic-metadata-records") },
    {
      title: "一部の型だけに当てはまる規則",
      layouts: ["dynamic-metadata-head"],
      rules: all("type-only-records", "file-operation-page-number", "path-terminator", "clustered-delete-mark-values"),
    },
  ],
  "index-info": [{ rules: all("unique-field-count", "field-length") }],
  "system-columns": [
    { rules: all("apply-system-columns", "secondary-update-system-columns", "integer-64-high-compressed") },
  ],
  "insert-body": [
    {
      rules: [
        ...all("insert-compare", "insert-compare-mismatch", "insert-end-length", "insert-mark"),
        { id: "log-mode", part: "rows.短い挿入の形" },
        { id: "short-insert-cursor" },
      ],
    },
  ],
  "update-body": [{ rules: all("update-null-field") }],
};
