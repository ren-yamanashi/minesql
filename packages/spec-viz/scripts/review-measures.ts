import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { siteCoverage } from "../plugins/site-coverage.ts";
import { writeModel } from "../plugins/spec-model.ts";
import { measuredFiles } from "../review/measures.ts";

// Writes into the directory given the measures of the tree this file is in: the counts of `vp run coverage` by group,
// and the words of each page (see review/measures.ts). The review runs it in the working tree and in the merge base.
const out = process.argv[2];
if (out === undefined) throw new Error("Give the directory to write the measures into");
const pages = await writeModel();
const { groups } = await siteCoverage(pages);
for (const [file, text] of measuredFiles(groups, pages)) {
  mkdirSync(dirname(join(out, file)), { recursive: true });
  writeFileSync(join(out, file), text);
}
