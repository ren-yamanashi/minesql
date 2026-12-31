import { MAX_VALUE } from "../server";

/** A value with the case of the rule of the model that gives it. */
export type Chosen = { value: number; part: string };

/** The counter rounded up to the values that the offset and the increment give: offset, offset + increment, and so on. */
const roundedUp = (counter: number, offset: number, increment: number): number =>
  counter <= offset ? offset : offset + Math.ceil((counter - offset) / increment) * increment;

/** The first value of a reservation, by the rule first-value. */
export function firstValue(counter: number, offset: number, increment: number): Chosen {
  if (increment === 1) return { value: counter, part: "cases.1" };
  const rounded = roundedUp(counter, offset, increment);
  if (rounded >= MAX_VALUE) return { value: counter, part: "cases.2" };
  return { value: rounded, part: "otherwise" };
}

export type Formula = { expression: string; result: number };

/** The formula of the next counter with its numbers, by the rule next-counter. */
export function formulaOf(first: number, offset: number, increment: number, wanted: number): Formula {
  const used = offset > wanted * increment ? 0 : offset;
  const distance = first < used ? used - first : first - used;
  const difference = first < used ? `${used} − ${first}` : `${first} − ${used}`;
  return {
    expression: `⌊(${difference}) / ${increment}⌋ × ${increment} + ${wanted} × ${increment} + ${used}`,
    result: Math.floor(distance / increment) * increment + wanted * increment + used,
  };
}

/** The next counter, by the rule next-counter-at-maximum. */
export function nextCounter(first: number, offset: number, increment: number, wanted: number): Chosen {
  if (MAX_VALUE - first - offset <= wanted * increment) return { value: MAX_VALUE, part: "cases.1" };
  if (offset * 2 >= MAX_VALUE) return { value: MAX_VALUE, part: "cases.2" };
  const { result } = formulaOf(first, offset, increment, wanted);
  if (result > MAX_VALUE) return { value: MAX_VALUE, part: "cases.3" };
  return { value: result, part: "otherwise" };
}
