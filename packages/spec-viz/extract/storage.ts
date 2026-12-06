import { inlineText, sectionLines } from "./markdown.ts";

export interface StoragePart {
  name: string;
  /** The part's directory, relative to the storage engine's directory (e.g. `003_buffer`). */
  dir: string;
}

const numbered = /^\d+\.\s/;

/** The parts listed in the 仕様 section of the storage engine's README (`1. name: [dir/](./dir/README.md)`). */
export function storageParts(readme: string): StoragePart[] {
  const lines = sectionLines(readme, "仕様") ?? [];
  return lines.flatMap((line) => {
    const match = /^\d+\.\s+(.+?):\s+\[[^\]]*\]\(\.\/([^/)]+)\//.exec(line);
    return match?.[1] && match[2] ? [{ name: match[1].trim(), dir: match[2] }] : [];
  });
}

/**
 * What a part's README says it covers: the lines of its 仕様 section before the numbered list of documents,
 * nested list items kept with their indentation.
 */
export function partDescription(readme: string): string[] {
  const lines = sectionLines(readme, "仕様") ?? [];
  const end = lines.findIndex((line) => numbered.test(line));
  return (end === -1 ? lines : lines.slice(0, end))
    .map((line) => inlineText(line.trimEnd()))
    .filter((line) => line.trim() !== "");
}
