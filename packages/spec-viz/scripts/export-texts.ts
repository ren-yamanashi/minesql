import { c4Model } from "../c4/generate.ts";
import { generatedTexts } from "../c4/texts.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleFlows } from "../extract/process-flows.ts";
import { specData } from "../extract/spec-data.ts";
import { specRoot } from "../plugins/spec-model.ts";
import { textsDir, writeNewTexts } from "../plugins/texts-files.ts";
import { generatedFlowTitles } from "../site/flows.ts";
import { generatedTableTexts, generatedUndrawn } from "../site/layouts.ts";

const spec = await specData(specRoot);
const texts = generatedTexts(c4Model(spec));
for (const module of spec.modules) {
  const page = texts[module.slug];
  if (!page) continue;
  const groups = moduleTables(specRoot, module);
  if (groups.length > 0) {
    page.layouts = generatedTableTexts(groups);
    const undrawn = generatedUndrawn(groups);
    if (Object.keys(undrawn).length > 0) page.undrawn = undrawn;
  }
  const flows = generatedFlowTitles(await moduleFlows(specRoot, module));
  if (Object.keys(flows).length > 0) page.flows = flows;
}
const written = writeNewTexts(textsDir, texts);
console.log(written.length > 0 ? `wrote ${written.join(", ")}` : "every page has its texts already");
