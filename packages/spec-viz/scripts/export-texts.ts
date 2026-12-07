import { c4Model } from "../c4/generate.ts";
import { generatedTexts } from "../c4/texts.ts";
import { moduleTables } from "../extract/module-tables.ts";
import { moduleFlows } from "../extract/process-flows.ts";
import { specData } from "../extract/spec-data.ts";
import { specRoot } from "../plugins/spec-model.ts";
import { textsDir, writeNewTexts } from "../plugins/texts-files.ts";
import { generatedFlowTitles } from "../site/flows.ts";
import { generatedTableTexts, generatedUndrawn } from "../site/layouts.ts";
import { generatedSequenceTitles } from "../site/sequences.ts";
import { generatedStateTexts } from "../site/states.ts";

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
  const flowGroups = await moduleFlows(specRoot, module);
  const flows = generatedFlowTitles(flowGroups);
  if (Object.keys(flows).length > 0) page.flows = flows;
  const sequences = generatedSequenceTitles(flowGroups);
  if (Object.keys(sequences).length > 0) page.sequences = sequences;
  const states = generatedStateTexts(flowGroups);
  if (Object.keys(states).length > 0) page.states = states;
}
const written = writeNewTexts(textsDir, texts);
console.log(written.length > 0 ? `wrote ${written.join(", ")}` : "every page has its texts already");
