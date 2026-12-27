/** What a record writes to lead to the next one, from the origins of both in the page. */
export const nextOffset = (origin: number, next: number): number => (next - origin + 65536) % 65536;
