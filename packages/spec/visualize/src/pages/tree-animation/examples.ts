import type { TreeExample } from "./example";
import { middleSplit, rightSplit, withoutSplit } from "./leaf-examples";
import { rootSplit } from "./root-example";

export const examples: readonly TreeExample[] = [withoutSplit, middleSplit, rightSplit, rootSplit];
