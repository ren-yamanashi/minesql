import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { LikeC4 } from "likec4";
import { tabLayouts } from "../c4/manual-layout.ts";
import { layoutsDir, layoutSuffix } from "../plugins/manual-layouts.ts";
import { generatedDir, writeModel } from "../plugins/spec-model.ts";

const [file, ...tabs] = process.argv.slice(2);
if (!file) {
  throw new Error(
    "usage: vp run layout:import <file.drawio> [tab ...] (each tab, or each tab named, is read into the view with its title)",
  );
}

await writeModel();
// Read as a source, not as the workspace: LikeC4 makes the ids of relations from the path of their file, and the
// layout written would change with where the package is.
const likec4 = await LikeC4.fromSource(readFileSync(join(generatedDir, "minesql.c4"), "utf8"), { logger: false });
const views = [...(await likec4.layoutedModel()).views()].map((view) => view.$view);
likec4.dispose();

for (const layout of tabLayouts(views, readFileSync(file, "utf8"), tabs)) {
  const out = join(layoutsDir, `${layout.id}${layoutSuffix}`);
  writeFileSync(out, `${JSON.stringify(layout, null, 2)}\n`);
  console.log(`wrote ${out}`);
}
