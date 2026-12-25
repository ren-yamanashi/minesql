// Writes each model of packages/spec-model as JSON under src/.generated, which the pages import.
import { execFileSync } from "node:child_process";
import { mkdirSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const modelPackage = join(here, "../../../spec-model");
const models = join(modelPackage, "models");
const out = join(here, "../src/.generated");

const modelDirs = readdirSync(models, { recursive: true, withFileTypes: true })
  .filter((entry) => entry.isFile() && entry.name === "module.cue")
  .map((entry) => relative(modelPackage, entry.parentPath));

for (const dir of modelDirs) {
  const json = execFileSync("go", ["tool", "cue", "export", `./${dir}`, "--out", "json"], {
    cwd: modelPackage,
    maxBuffer: 64 * 1024 * 1024,
  });
  const file = join(out, `${relative("models", dir)}.json`);
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, json);
  console.log(`${dir} -> ${relative(join(here, ".."), file)}`);
}
