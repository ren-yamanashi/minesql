const fence = /^\s*```/;
const closingFence = /^\s*```\s*$/;

/**
 * The lines of the section that starts with the heading `## <title>`, up to the next heading of level 2 or higher.
 * Headings inside code fences are not headings.
 */
export function sectionLines(markdown: string, title: string): string[] | undefined {
  const lines = markdown.split("\n");
  let inFence = false;
  let start: number | undefined;
  for (const [index, line] of lines.entries()) {
    if (fence.test(line)) inFence = !inFence;
    if (inFence || !/^#{1,2} /.test(line)) continue;
    if (start !== undefined) return lines.slice(start, index);
    if (line.replace(/^## /, "").trim() === title) start = index + 1;
  }
  return start === undefined ? undefined : lines.slice(start);
}

/** The lines before the first subsection (`### `) of a section. */
export function beforeSubsections(lines: string[]): string[] {
  let inFence = false;
  for (const [index, line] of lines.entries()) {
    if (fence.test(line)) inFence = !inFence;
    if (!inFence && line.startsWith("### ")) return lines.slice(0, index);
  }
  return lines;
}

/** The contents of the ```mermaid blocks in the lines. */
export function mermaidBlocks(lines: string[]): string[] {
  const blocks: string[] = [];
  let current: string[] | undefined;
  let inOtherFence = false;
  for (const line of lines) {
    if (current) {
      if (fence.test(line)) {
        blocks.push(current.join("\n"));
        current = undefined;
      } else current.push(line);
    } else if (inOtherFence) inOtherFence = !closingFence.test(line);
    else if (/^\s*```mermaid\s*$/.test(line)) current = [];
    else inOtherFence = fence.test(line);
  }
  return blocks;
}

export interface NamedItem {
  name: string;
  description: string;
}

/** The top-level list items of the form `- name: description` (outside code fences). */
export function topLevelItems(lines: string[]): NamedItem[] {
  const items: NamedItem[] = [];
  let inFence = false;
  for (const line of lines) {
    if (fence.test(line)) inFence = !inFence;
    const match = inFence ? null : /^- (.+?): (.+)$/.exec(line);
    if (match?.[1] && match[2]) items.push({ name: match[1].trim(), description: inlineText(match[2].trim()) });
  }
  return items;
}

/** Markdown links replaced by their text, so that the text reads on its own in a tooltip. */
export function inlineText(text: string): string {
  return text.replace(/\[([^\]]+)\]\([^)]*\)/g, "$1");
}

/** The cells of the rows of the first table in the lines (header and separator excluded). */
export function tableRows(lines: string[]): string[][] {
  const rows = lines.filter((line) => line.trimStart().startsWith("|"));
  return rows.slice(2).map((row) =>
    row
      .trim()
      .replace(/^\||\|$/g, "")
      .split("|")
      .map((cell) => cell.trim()),
  );
}
