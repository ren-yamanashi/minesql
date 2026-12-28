// Writes each model of spec/model as JSON under src/.generated, which the pages import, with the names of all the modules.
import { execFileSync } from "node:child_process";
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const modelPackage = join(here, "../../model");
const models = join(modelPackage, "models");
const docs = join(here, "../../docs");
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

// A model names a module that has no model yet by the directory of its document, whose title is the name of the module.
// The directories of the modules are numbered, unlike those beside them
const names = readdirSync(docs, { recursive: true, withFileTypes: true })
  .filter((entry) => entry.isFile() && entry.name === "README.md")
  .map((entry) => {
    const title = /^# (.+)$/m.exec(readFileSync(join(entry.parentPath, entry.name), "utf8"))?.[1];
    return [relative(docs, entry.parentPath), title] as const;
  })
  .filter(([dir, title]) => title !== undefined && /^(\d+_[^/]+\/?)+$/.test(dir))
  .sort(([a], [b]) => a.localeCompare(b));
writeFileSync(join(out, "modules.json"), `${JSON.stringify(Object.fromEntries(names), null, 2)}\n`);
console.log(`${names.length} names -> src/.generated/modules.json`);
