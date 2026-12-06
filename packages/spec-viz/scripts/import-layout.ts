import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { LikeC4 } from "likec4";
import { readDrawio } from "../c4/drawio.ts";
import { manualLayout } from "../c4/manual-layout.ts";
import { overviewViewId } from "../c4/overview.ts";
import { layoutsDir, layoutSuffix } from "../plugins/manual-layouts.ts";
import { generatedDir, writeModel } from "../plugins/spec-model.ts";

const [file] = process.argv.slice(2);
if (!file)
  throw new Error("usage: vp run layout:import <file.drawio> (the overview is read from the tab with its title)");

await writeModel();
// Read as a source, not as the workspace: LikeC4 makes the ids of relations from the path of their file, and the
// layout written would change with where the package is.
const likec4 = await LikeC4.fromSource(readFileSync(join(generatedDir, "minesql.c4"), "utf8"), { logger: false });
const view = (await likec4.layoutedModel()).view(overviewViewId).$view;
likec4.dispose();

const layout = manualLayout(view, readDrawio(readFileSync(file, "utf8"), view.title ?? overviewViewId));
const out = join(layoutsDir, `${overviewViewId}${layoutSuffix}`);
writeFileSync(out, `${JSON.stringify(layout, null, 2)}\n`);
console.log(`wrote ${out}`);
