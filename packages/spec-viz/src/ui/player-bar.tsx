import { type ReactNode, useEffect, useRef } from "react";
import texts from "virtual:ui-texts";
import { fill } from "../../site/ui-texts.ts";
import { Button } from "./button.tsx";
import { HiddenText } from "./decor.tsx";
import { autoplays } from "./motion.ts";

/** A place the playback can go next, at a branch. */
export interface PlayerOption {
  key: string;
  label: string;
  onChoose: () => void;
  /** Called with true while the option is under the mouse or has the focus, and with false after. */
  onPreview?: (previewed: boolean) => void;
}

interface PlayerBarProps {
  /** What is played (the diagram's title). */
  name: string;
  /** The diagram is drawn: the playback can start. */
  ready: boolean;
  playing: boolean;
  /** The playback is at its end: playing starts it again. */
  ended: boolean;
  canBack: boolean;
  canForward: boolean;
  /** Where the playback stands, shown beside the buttons. */
  status: string;
  /** What a screen reader says when the playback moves: where it stands and what it shows there. */
  announcement: string;
  onPlay: () => void;
  onPause: () => void;
  onBack: () => void;
  onForward: () => void;
  /** At a branch: the places to go, after the name of the branch (`lead`). */
  options?: PlayerOption[] | undefined;
  lead?: ReactNode;
}

/**
 * The controls of a playback: play or pause (not shown when nothing should move on its own), a step back, a step
 * forward, where it stands, and at a branch the buttons of the places to go. The bar stays in sight while the diagram
 * scrolls under it.
 */
export function PlayerBar(props: PlayerBarProps) {
  const { name, ready, playing, ended, canBack, canForward, status, announcement, options, lead } = props;
  const words = texts.playback;
  const bar = useKeptFocus();
  return (
    <div className="flow-bar" ref={bar}>
      <fieldset className="flow-controls" aria-label={fill(words.controls, { title: name })}>
        {autoplays() &&
          (playing ? (
            <Button onClick={props.onPause}>{words.pause}</Button>
          ) : (
            <Button onClick={props.onPlay} disabled={!ready}>
              {ended ? words.replay : words.play}
            </Button>
          ))}
        <Button onClick={props.onBack} disabled={!canBack}>
          {words.back}
        </Button>
        <Button onClick={props.onForward} disabled={!ready || !canForward}>
          {words.forward}
        </Button>
        <span className="flow-status">{status}</span>
        <HiddenText live>{announcement}</HiddenText>
      </fieldset>
      {options && options.length > 0 && (
        <fieldset className="flow-options" aria-label={words.options}>
          {lead}
          {options.map((option) => (
            <Button key={option.key} kind="option" onClick={option.onChoose} onPreview={option.onPreview}>
              {option.label}
            </Button>
          ))}
        </fieldset>
      )}
    </div>
  );
}

/**
 * Keeps the focus in the bar when the button that has it goes (a branch's button once chosen) or is disabled (the
 * step forward at the end): it moves to the bar's first button that can be pressed.
 */
function useKeptFocus() {
  const bar = useRef<HTMLDivElement>(null);
  const focused = useRef<HTMLButtonElement | null>(null);
  useEffect(() => {
    const element = bar.current;
    if (!element) return undefined;
    const onFocusIn = (event: FocusEvent) => {
      focused.current = event.target instanceof HTMLButtonElement ? event.target : null;
    };
    const onFocusOut = (event: FocusEvent) => {
      if (event.relatedTarget) focused.current = null;
    };
    element.addEventListener("focusin", onFocusIn);
    element.addEventListener("focusout", onFocusOut);
    return () => {
      element.removeEventListener("focusin", onFocusIn);
      element.removeEventListener("focusout", onFocusOut);
    };
  }, []);
  useEffect(() => {
    const button = focused.current;
    if (!button || (button.isConnected && !button.disabled)) return;
    const lost = [document.body, null, button].includes(document.activeElement as HTMLElement | null);
    if (!lost) return;
    bar.current?.querySelector<HTMLButtonElement>("button:not(:disabled)")?.focus();
  });
  return bar;
}
