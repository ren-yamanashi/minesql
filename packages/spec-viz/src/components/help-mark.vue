<script setup lang="ts">
import { computed, ref, useTemplateRef } from "vue";
import { inlineSegments } from "../inline-code.ts";

const { label, lines } = defineProps<{
  /** The node's label, for the button's accessible name and the tooltip's heading. */
  label: string;
  /** The explanation, one entry per line of the specification (leading spaces keep a nested list's indentation). */
  lines: string[];
}>();

const button = useTemplateRef<HTMLButtonElement>("button");
const position = ref<{ left: number; top: number }>();
const paragraphs = computed(() =>
  lines.map((line) => ({ indent: line.length - line.trimStart().length, line, segments: inlineSegments(line.trim()) })),
);

const show = () => {
  const rect = button.value?.getBoundingClientRect();
  // The tooltip is at most 28rem (448px) wide: near the right edge it opens to the left of the mark.
  if (rect) position.value = { left: Math.max(8, Math.min(rect.right + 8, window.innerWidth - 470)), top: rect.bottom + 4 };
};
const hide = () => {
  position.value = undefined;
};
</script>

<template>
  <button
    ref="button"
    type="button"
    class="help-mark"
    :aria-label="`${label} の説明`"
    @mouseenter="show"
    @mouseleave="hide"
    @focus="show"
    @blur="hide"
    @click.stop
  >
    ❔
  </button>
  <Teleport to="body">
    <div
      v-if="position"
      class="help-tooltip"
      role="tooltip"
      :style="{ left: `${position.left}px`, top: `${position.top}px` }"
    >
      <p class="heading">{{ label }}</p>
      <p
        v-for="paragraph in paragraphs"
        :key="paragraph.line"
        class="line"
        :style="{ paddingInlineStart: `${paragraph.indent * 0.5}em` }"
      >
        <template v-for="segment in paragraph.segments" :key="segment.start">
          <code v-if="segment.code">{{ segment.text }}</code>
          <template v-else>{{ segment.text }}</template>
        </template>
      </p>
    </div>
  </Teleport>
</template>

<style scoped>
.help-mark {
  display: grid;
  place-items: center;
  width: 22px;
  height: 22px;
  padding: 0;
  border: 1px solid #d0d7de;
  border-radius: 50%;
  background: #fff;
  font-size: 12px;
  line-height: 1;
  cursor: help;
  box-shadow: 0 1px 2px rgb(0 0 0 / 12%);
}

.help-tooltip {
  position: fixed;
  z-index: 10;
  max-width: min(28rem, calc(100vw - 2rem));
  padding: 0.75rem 1rem;
  border: 1px solid #d0d7de;
  border-radius: 8px;
  background: #fff;
  box-shadow: 0 8px 24px rgb(0 0 0 / 15%);
  font-size: 14px;
  line-height: 1.6;
  pointer-events: none;

  & .heading {
    margin: 0 0 0.25rem;
    font-weight: 700;
  }

  & .line {
    margin: 0;
  }

  & code {
    padding: 0 0.25em;
    border-radius: 4px;
    background: #eff1f3;
    font-size: 0.9em;
  }
}
</style>
