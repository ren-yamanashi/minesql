import type { PageFlowGroup, PageNote } from "./flows.ts";
import type { PageClassDiagram } from "./models.ts";
import type { SitePage } from "./pages.ts";
import type { PageStateDiagram } from "./states.ts";
import type { PageTreeNode } from "./trees.ts";

/** The notes without those `hidden` has, each left out with the notes nested in it. */
function withoutHiddenNotes(notes: PageNote[], hidden: ReadonlySet<string>): PageNote[] {
  return notes.flatMap((note) =>
    hidden.has(note.text) ? [] : [{ text: note.text, children: withoutHiddenNotes(note.children, hidden) }],
  );
}

/** The notes keyed by drawings or sections without those `hidden` has, and without a key whose notes are all hidden. */
function notesWithout(notes: Record<string, PageNote[]>, hidden: ReadonlySet<string>): Record<string, PageNote[]> {
  return Object.fromEntries(
    Object.entries(notes).flatMap(([id, own]) => {
      const kept = withoutHiddenNotes(own, hidden);
      return kept.length > 0 ? [[id, kept] as const] : [];
    }),
  );
}

const without = (texts: string[], hidden: ReadonlySet<string>) => texts.filter((text) => !hidden.has(text));

function treeWithout(nodes: PageTreeNode[], hidden: ReadonlySet<string>): PageTreeNode[] {
  return nodes.map((node) => ({
    ...node,
    description: without(node.description, hidden),
    children: treeWithout(node.children, hidden),
  }));
}

/**
 * The state diagram with its list of events below it without the items `hidden` has, and without the list when its
 * title is hidden or no item is left.
 */
function stateWithout(state: PageStateDiagram, hidden: ReadonlySet<string>): PageStateDiagram {
  const { events, ...rest } = state;
  if (!events) return state;
  const items = without(events.items, hidden);
  return hidden.has(events.title) || items.length === 0 ? rest : { ...rest, events: { ...events, items } };
}

/**
 * The group without the texts of the specification `hidden` has where the page takes them as text beside a drawing:
 * the notes below its drawings, the items above its tables and its bands, the descriptions of the nodes of its trees,
 * the items its matrices mark rows with, the labels of the lines of its drawings of links, and the events below its
 * state diagrams. A note, an item above a band or a mark is left out with the items nested in it.
 */
export function groupWithoutHidden(group: PageFlowGroup, hidden: ReadonlySet<string>): PageFlowGroup {
  const { notes, ...rest } = group;
  const { choices, bands, trees, matrices, links, states } = rest;
  const keptNotes = notesWithout(notes ?? {}, hidden);
  return {
    ...rest,
    ...(Object.keys(keptNotes).length > 0 ? { notes: keptNotes } : {}),
    ...(choices && {
      choices: choices.map(({ intro, ...table }) =>
        intro === undefined || hidden.has(intro) ? table : { ...table, intro },
      ),
    }),
    ...(bands && { bands: bands.map((band) => ({ ...band, above: withoutHiddenNotes(band.above, hidden) })) }),
    ...(trees && { trees: trees.map((tree) => ({ ...tree, roots: treeWithout(tree.roots, hidden) })) }),
    ...(matrices && {
      matrices: matrices.map((matrix) => ({
        ...matrix,
        rows: matrix.rows.map(({ mark, ...row }) => {
          const [first, ...nested] = mark ?? [];
          return first === undefined || hidden.has(first) ? row : { ...row, mark: [first, ...without(nested, hidden)] };
        }),
      })),
    }),
    ...(links && {
      links: links.map((drawing) => ({
        ...drawing,
        lines: drawing.lines.map(({ label, ...line }) =>
          label === undefined || hidden.has(label) ? line : { ...line, label },
        ),
      })),
    }),
    ...(states && { states: states.map((state) => stateWithout(state, hidden)) }),
  };
}

/** The class diagram without the texts `hidden` has in the descriptions of its classes and in the notes below it. */
function classesWithout(diagram: PageClassDiagram, hidden: ReadonlySet<string>): PageClassDiagram {
  const { notes, ...rest } = diagram;
  const kept = withoutHiddenNotes(notes ?? [], hidden);
  return {
    ...rest,
    classes: diagram.classes.map((own) => ({ ...own, description: without(own.description, hidden) })),
    ...(kept.length > 0 ? { notes: kept } : {}),
  };
}

/**
 * The page without the texts of the specification `hidden` has (the parts the tables of support tell) where it takes
 * them as text beside a drawing: in its groups of drawings (see groupWithoutHidden), in the notes below its further
 * diagrams, in the descriptions of the classes of its class diagrams and the notes below those, and in the notes at the
 * end of the sections of its relation's parts. The ways that show a section's parts as written keep them (see
 * site/support-coverage.ts).
 */
export function withoutHidden(page: SitePage, hidden: ReadonlySet<string>): SitePage {
  if (hidden.size === 0) return page;
  const { flows, mainFlow, moreDiagrams, classes, relation, relationShown } = page;
  return {
    ...page,
    ...(moreDiagrams && {
      moreDiagrams: moreDiagrams.map(({ notes, ...rest }) => {
        const kept = withoutHiddenNotes(notes ?? [], hidden);
        return kept.length > 0 ? { ...rest, notes: kept } : rest;
      }),
    }),
    ...(flows && { flows: flows.map((group) => groupWithoutHidden(group, hidden)) }),
    ...(mainFlow && { mainFlow: { ...mainFlow, group: groupWithoutHidden(mainFlow.group, hidden) } }),
    ...(classes && { classes: classes.map((diagram) => classesWithout(diagram, hidden)) }),
    ...(relation?.notes && { relation: { ...relation, notes: notesWithout(relation.notes, hidden) } }),
    ...(relationShown?.notes && {
      relationShown: { ...relationShown, notes: notesWithout(relationShown.notes, hidden) },
    }),
  };
}
