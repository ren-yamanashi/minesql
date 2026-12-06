export interface Segment {
  code: boolean;
  /** The segment's offset in the line, which tells segments of one line apart. */
  start: number;
  text: string;
}

/** A line of the specification split at its code spans (`…`), so that they can be shown as code. */
export function inlineSegments(line: string): Segment[] {
  const segments: Segment[] = [];
  let start = 0;
  for (const [index, text] of line.split("`").entries()) {
    if (text !== "") segments.push({ code: index % 2 === 1, start, text });
    start += text.length + 1;
  }
  return segments;
}
