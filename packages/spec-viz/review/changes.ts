import { coverageFile, pagePath } from "./measures.ts";

/**
 * How many lines `after` adds to `before` and how many it removes: the lines out of the longest run of lines both keep
 * in the same order.
 */
export function lineChanges(before: string[], after: string[]): { added: number; removed: number } {
  let start = 0;
  while (start < before.length && start < after.length && before[start] === after[start]) start += 1;
  let end = 0;
  while (
    end < before.length - start &&
    end < after.length - start &&
    before[before.length - 1 - end] === after[after.length - 1 - end]
  ) {
    end += 1;
  }
  const removedPart = before.slice(start, before.length - end);
  const addedPart = after.slice(start, after.length - end);
  let previous = new Uint32Array(addedPart.length + 1);
  for (const line of removedPart) {
    const row = new Uint32Array(addedPart.length + 1);
    addedPart.forEach((other, index) => {
      row[index + 1] =
        line === other ? (previous[index] ?? 0) + 1 : Math.max(previous[index + 1] ?? 0, row[index] ?? 0);
    });
    previous = row;
  }
  const kept = previous[addedPart.length] ?? 0;
  return { added: addedPart.length - kept, removed: removedPart.length - kept };
}

/**
 * What changed from the measures of the merge base to those of the working tree: each group whose counts changed, then
 * each page whose words changed (with how many lines were added and removed) or that only one of them has. Empty when
 * nothing changed.
 */
export function measureChanges(base: Map<string, string>, head: Map<string, string>): string[] {
  const files = [...new Set([...head.keys(), ...base.keys()])].filter((file) => file !== coverageFile);
  return [
    ...coverageChanges(base.get(coverageFile) ?? "", head.get(coverageFile) ?? ""),
    ...files.flatMap((file) => {
      const [before, after] = [base.get(file), head.get(file)];
      if (before === after) return [];
      const path = pagePath(file);
      const what = path === undefined ? file : `page ${path}`;
      if (before === undefined) return [`${what}: not in the merge base`];
      if (after === undefined) return [`${what}: not in the working tree`];
      const { added, removed } = lineChanges(before.split("\n"), after.split("\n"));
      return [`${what}: ${lines(added)} added, ${lines(removed)} removed`];
    }),
  ];
}

function coverageChanges(base: string, head: string): string[] {
  const byGroup = (text: string) =>
    new Map(
      text
        .split("\n")
        .filter((line) => line.includes(": "))
        .map((line) => [line.slice(0, line.indexOf(": ")), line.slice(line.indexOf(": ") + 2)] as const),
    );
  const [before, after] = [byGroup(base), byGroup(head)];
  return [...new Set([...after.keys(), ...before.keys()])].flatMap((group) => {
    const [was, now] = [before.get(group), after.get(group)];
    if (was === now) return [];
    return [`coverage ${group}: ${was ?? "not counted"} → ${now ?? "not counted"}`];
  });
}

const lines = (count: number) => `${count} ${count === 1 ? "line" : "lines"}`;
