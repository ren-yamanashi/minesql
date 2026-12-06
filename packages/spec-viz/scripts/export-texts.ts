import { c4Model } from "../c4/generate.ts";
import { generatedTexts } from "../c4/texts.ts";
import { specData } from "../extract/spec-data.ts";
import { specRoot } from "../plugins/spec-model.ts";
import { textsDir, writeNewTexts } from "../plugins/texts-files.ts";

const written = writeNewTexts(textsDir, generatedTexts(c4Model(await specData(specRoot))));
console.log(written.length > 0 ? `wrote ${written.join(", ")}` : "every page has its texts already");
