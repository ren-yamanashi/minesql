import type { Box } from "../../map/view";
import { CLEANER, type DoublewriteFile, files, type Region, SINGLE, SLOTS } from "./doublewrite-files";

/** Room between the edge of a box and what it holds. */
export const PAD = 12;
const GAP = 24;
/** Room in a file above its pages for its name, and below them for its size. */
const ABOVE = 46;
const BELOW = 92;
const STRIP = 130;
const FILE_HEIGHT = ABOVE + STRIP + BELOW;
/** Room below the files for the name of the directory, where no arrow comes down. */
export const NAME_ROOM = 42;

/** The directory of the files in the panel, as wide as the panel has room. */
export const DIRECTORY: Box = { x: 20, y: 320, width: 1080, height: PAD + FILE_HEIGHT + NAME_ROOM };

const pagesOf = ({ regions }: DoublewriteFile): number => regions.reduce((sum, { pages }) => sum + pages, 0);

const room = DIRECTORY.width - 2 * PAD - (files.length - 1) * GAP - files.length * 2 * PAD;

/** How wide one page is drawn, the same in every file, so that the widths show the sizes. */
export const PER_PAGE = room / files.reduce((sum, file) => sum + pagesOf(file), 0);

const widthOf = (file: DoublewriteFile): number => pagesOf(file) * PER_PAGE + 2 * PAD;

/** A file in the panel: its box, the strip of its pages in the box, and the parts of the strip. */
export type PlacedFile = Omit<DoublewriteFile, "regions"> & {
  box: Box;
  strip: Box;
  regions: (Region & { box: Box })[];
};

export const placedFiles: PlacedFile[] = files.map((file, at) => {
  const x = DIRECTORY.x + PAD + files.slice(0, at).reduce((sum, before) => sum + widthOf(before) + GAP, 0);
  const y = DIRECTORY.y + PAD;
  const strip = { x: x + PAD, y: y + ABOVE, width: pagesOf(file) * PER_PAGE, height: STRIP };
  return {
    ...file,
    box: { x, y, width: widthOf(file), height: FILE_HEIGHT },
    strip,
    regions: file.regions.map((region) => ({
      ...region,
      box: { ...strip, x: strip.x + region.from * PER_PAGE, width: region.pages * PER_PAGE },
    })),
  };
});

const THREAD = { y: 130, height: 56 };
const threadBottom = THREAD.y + THREAD.height;
/** How far the box of a thread reaches beside its arrows. */
const BESIDE = { cleaner: 90, single: 150 };

/** A write of a thread: the line it goes down, the top of what it writes to, and its name. */
type Drop = { x: number; to: number; text: string };

const middleOf = (boxes: Box[]): number => {
  const right = boxes.at(-1) ?? boxes[0];
  return (boxes[0].x + right.x + right.width) / 2;
};

/** To the file, above its parts for the pages written together: the model does not say which part a write takes. */
const cleanerDrops: Drop[] = placedFiles.map(({ box, regions, write }) => ({
  x: middleOf(regions.filter(({ name }) => name !== SLOTS).map((region) => region.box)),
  to: box.y,
  text: write,
}));

/** Into the slots, which is as far as the model says where a single page goes. */
const singleDrops: Drop[] = placedFiles.flatMap(({ regions }) =>
  regions
    .filter(({ name }) => name === SLOTS)
    .map(({ box }) => ({ x: box.x + box.width / 2, to: box.y, text: SINGLE.write })),
);

const threadOver = (name: string, drops: Drop[], beside: number): { name: string; box: Box } => {
  const lines = drops.map(({ x }) => x);
  const left = Math.min(...lines) - beside;
  return { name, box: { x: left, ...THREAD, width: Math.max(...lines) + beside - left } };
};

/** The threads that write to the files, each above the arrows of its writes. */
export const threads = [
  threadOver(CLEANER, cleanerDrops, BESIDE.cleaner),
  threadOver(SINGLE.thread, singleDrops, BESIDE.single),
];

/** An arrow with its head at the end of the path, and the text right of it. */
export type Arrow = { path: string; text: string; x: number; y: number };

/** From a thread down to where the copies of a write go: a file, or the slots of a file. */
export const arrows: Arrow[] = [...cleanerDrops, ...singleDrops].map(({ x, to, text }) => ({
  path: `M${x} ${threadBottom} V${to - 3}`,
  text,
  x: x + 10,
  y: (threadBottom + DIRECTORY.y) / 2 + 4,
}));
