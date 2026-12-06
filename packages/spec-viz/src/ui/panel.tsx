import { type ReactNode, useEffect, useId, useRef } from "react";
import { Button } from "./button.tsx";

interface PanelProps {
  className?: string;
  /** The class of the line with the title and the button that closes the panel. */
  headClassName?: string;
  title: string;
  closeLabel: string;
  onClose: () => void;
  children: ReactNode;
}

/**
 * Content opened in place by a button. The focus moves to its button that closes it, and back to the button that
 * opened it when it closes. Escape closes it.
 */
export function Panel({ className, headClassName, title, closeLabel, onClose, children }: PanelProps) {
  const id = useId();
  const panel = useRef<HTMLElement>(null);
  const close = useRef(onClose);
  useEffect(() => {
    close.current = onClose;
  });
  useEffect(() => {
    const element = panel.current;
    // Escape pressed on anything in the panel.
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") close.current();
    };
    element?.addEventListener("keydown", onKey);
    return () => element?.removeEventListener("keydown", onKey);
  }, []);
  useEffect(() => {
    const opener = document.activeElement;
    panel.current?.querySelector("button")?.focus();
    return () => {
      // Only when the focus went with the panel: a step of the playback that closes it keeps its own focus.
      const lost = document.activeElement === null || document.activeElement === document.body;
      if (lost && opener instanceof HTMLElement && opener.isConnected) opener.focus();
    };
  }, []);
  return (
    <section className={className} aria-labelledby={id} ref={panel}>
      <div className={headClassName}>
        <span id={id}>{title}</span>
        <Button onClick={onClose}>{closeLabel}</Button>
      </div>
      {children}
    </section>
  );
}
