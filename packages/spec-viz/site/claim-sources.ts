/** Where a link to the MySQL source on GitHub points: the file's path in the repository, and its lines. */
export interface SourcePlace {
  file: string;
  /** The first and the last line, the same for one line; none for the whole file. */
  lines?: [number, number];
}

const sourceUrl = /^https:\/\/github\.com\/mysql\/mysql-server\/blob\/[0-9a-f]+\/([^#?]+)(?:#L(\d+)(?:-L(\d+))?)?$/;

/** The file and the lines a link to the MySQL source on GitHub points at; undefined for another link. */
export function sourcePlace(url: string): SourcePlace | undefined {
  const match = sourceUrl.exec(url);
  if (!match?.[1]) return undefined;
  const file = decodeURIComponent(match[1]);
  if (match[2] === undefined) return { file };
  const first = Number(match[2]);
  return { file, lines: [first, match[3] === undefined ? first : Number(match[3])] };
}

/** The place as it is read: `plugin/x/src/session.cc:155-162`, or the path alone for the whole file. */
export function placeText({ file, lines }: SourcePlace): string {
  if (!lines) return file;
  return lines[0] === lines[1] ? `${file}:${lines[0]}` : `${file}:${lines[0]}-${lines[1]}`;
}

/** The last part of the file's path (`session.cc`). */
export const fileName = (file: string): string => file.slice(file.lastIndexOf("/") + 1);
