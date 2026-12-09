import type { SpecSections } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { parseScenarios, type ScenarioSet } from "../extract/scenarios.ts";
import { unsaidChanges } from "./box-changes.ts";
import type { PageFlowGroup } from "./flows.ts";
import { findSection } from "./section-coverage.ts";

/** The scenarios of a model of models/ as the page plays them, placed with the page's other diagrams (`at`). */
export interface PageScenarios {
  /** The model's file (`dispatcher/expect-stack.md`). */
  id: string;
  /** Empty when the page shows no title above the scenarios. */
  title: string;
  at: number;
  set: ScenarioSet;
}

/**
 * The models of scenarios among the models the page draws (`models`, of any module: a child page draws those of its
 * module's directory), each placed at the heading of the first section it is drawn from, which is to be a section of
 * the page's documents (`documents`); the other sections may be of any document of the specification. Throws, listing
 * every mismatch: a section that is not there, a model the site cannot read (see parseScenarios) or whose step changes
 * a box without a word for it (see unsaidChanges), a model without a title in the page's texts (`titles`), and a title
 * of no model. `page` names the page in the errors.
 */
export function pageScenarios(
  models: ModelDiagram[],
  titles: Record<string, string> | undefined,
  documents: DocumentLines[],
  spec: SpecSections,
  page: string,
): PageScenarios[] {
  const own = models.filter((model) => model.kind === "scenario");
  const errors = Object.keys(titles ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${page} scenarios: ${id} is not a model of scenarios the page draws`);
  const read = own.flatMap((model) => {
    const where = `models/${model.id}`;
    const title = titles?.[model.id];
    if (title === undefined) errors.push(`${page} scenarios: no title for ${model.id}`);
    const [first = "", ...rest] = model.from;
    const document = documents.find((candidate) => first.startsWith(`${candidate.document}#`));
    const section = document?.sections.find((candidate) => candidate.id === first);
    if (!document || !section) errors.push(`${where}: ${first} is not a section of the page's documents`);
    errors.push(
      ...rest
        .filter((id) => !findSection(spec, id))
        .map((id) => `${where}: ${id} is not a section of the specification with a text of its own`),
    );
    try {
      const set = parseScenarios(model.source, where);
      const unsaid = unsaidChanges(set, where);
      errors.push(...unsaid);
      if (unsaid.length > 0 || title === undefined || !document || !section) return [];
      return [{ id: model.id, title, at: document.offset + section.line, set }];
    } catch (error) {
      errors.push(error instanceof Error ? error.message : String(error));
      return [];
    }
  });
  if (errors.length > 0) throw new Error(`the scenarios cannot be drawn:\n${errors.join("\n")}`);
  return read;
}

/** The page's flow groups with the scenarios in the group of the module. */
export function withScenarios(groups: PageFlowGroup[], scenarios: PageScenarios[]): PageFlowGroup[] {
  if (scenarios.length === 0) return groups;
  const own = groups.find((group) => group.part === undefined);
  if (!own) return [{ flows: [], scenarios }, ...groups];
  return groups.map((group) => (group === own ? { ...group, scenarios } : group));
}
