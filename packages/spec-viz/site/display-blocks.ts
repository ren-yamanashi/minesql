import type { ClaimEntry } from "../extract/claims.ts";
import { type PageClaims, pageClaim } from "./claims.ts";
import { displayNodes, displayPhrasing } from "./display-inline.ts";
import { shownText, type TextDisplay } from "./display-words.ts";
import type { SpecBlock } from "./relation-blocks.ts";
import type { ShownSection } from "./relation-content.ts";
import type { RelationShown } from "./relation-split.ts";

const entryWith = (entry: ClaimEntry, display: TextDisplay): ClaimEntry => ({
  text: displayPhrasing(entry.text, display),
  notes: entry.notes.map((note) => entryWith(note, display)),
});

/**
 * The claims as the page writes them (see TextDisplay): the paragraphs under their heading, the headings of their
 * subsections, each claim with the lines under it (and the words the reader's filter looks for in it), and the texts
 * they show.
 */
export function claimsWithDisplay(list: PageClaims, display: TextDisplay): PageClaims {
  return {
    ...list,
    intro: displayNodes(list.intro, display),
    groups: list.groups.map((group) => ({
      ...group,
      heading: displayPhrasing(group.heading, display),
      claims: group.claims.map((claim) => pageClaim(entryWith(claim, display))),
    })),
    texts: list.texts.map((text) => shownText(display, text)),
  };
}

function blockWith(block: SpecBlock, display: TextDisplay): SpecBlock {
  if (block.kind === "markdown") return { ...block, node: displayNodes([block.node], display)[0] ?? block.node };
  if (block.kind === "heading") return { ...block, children: displayPhrasing(block.children, display) };
  return block;
}

const blocksWith = (blocks: SpecBlock[], display: TextDisplay) => blocks.map((block) => blockWith(block, display));

function sectionWith(shown: ShownSection, display: TextDisplay): ShownSection {
  return {
    ...shown,
    heading: shownText(display, shown.heading),
    blocks: blocksWith(shown.blocks, display),
    letters: shown.letters.map((letter) => ({
      ...letter,
      heading: shownText(display, letter.heading),
      blocks: blocksWith(letter.blocks, display),
    })),
  };
}

/**
 * What a page shows of its relation's texts as the page writes it (see TextDisplay): the Markdown and the headings of
 * the sections of the specification its parts show as written, the headings of those sections and of the rows of the
 * comparison, and the texts they show. The headings of the steps of the main flow stay as written: the page finds the
 * step of a note of the stage by its heading.
 */
export function relationWithDisplay(shown: RelationShown, display: TextDisplay): RelationShown {
  const { why, journey, inside, details } = shown.parts;
  const { flow, frame } = inside ?? {};
  const blocks = (list: SpecBlock[]) => blocksWith(list, display);
  return {
    ...shown,
    parts: {
      ...shown.parts,
      ...(why && {
        why: {
          ...why,
          features: blocks(why.features),
          rows: why.rows.map(([title = "", ...cells]) => [shownText(display, title), ...cells]),
        },
      }),
      ...(journey && { journey: { ...journey, layers: sectionWith(journey.layers, display) } }),
      ...(inside && {
        inside: {
          ...inside,
          ...(flow && {
            flow: {
              ...flow,
              intro: blocks(flow.intro),
              steps: flow.steps.map((step) => ({ ...step, extra: blocks(step.extra) })),
            },
          }),
          ...(frame && {
            frame: { ...frame, before: blocks(frame.before), beside: blocks(frame.beside), after: blocks(frame.after) },
          }),
        },
      }),
      ...(details && {
        details: {
          ...details,
          sections: details.sections.map((section) => sectionWith(section, display)),
          ...(details.notes && { notes: sectionWith(details.notes, display) }),
        },
      }),
    },
    ...(shown.texts && { texts: shown.texts.map((text) => shownText(display, text)) }),
  };
}
