import type { ReactNode, Ref } from "react";

interface ButtonProps {
  /**
   * `control` is a control of the page (a playback's), `option` a choice of where to go next framed in the page's
   * color, and `plain` a button that takes its whole look from `className` (a link in the text, the frame's buttons).
   */
  kind?: "control" | "option" | "plain";
  /** The id of the button, for a move back to it from another part of the page. */
  id?: string;
  className?: string;
  onClick: () => void;
  disabled?: boolean;
  /** Called with true while the button is under the mouse or has the focus, and with false after. */
  onPreview?: (previewed: boolean) => void;
  /** What a screen reader calls the button, when what it shows does not name it (an icon, nothing). */
  name?: string;
  /** For a button that shows and hides a part of the page: the part's id, and whether it is shown. */
  shows?: { id: string; shown: boolean };
  /** For a button that stays pressed until pressed again (one that selects a part of a drawing): whether it is. */
  pressed?: boolean;
  ref?: Ref<HTMLButtonElement>;
  children?: ReactNode;
}

const looks = { control: "button", option: "button button-option", plain: "" } as const;

/** A button of the site. */
export function Button(props: ButtonProps) {
  const {
    kind = "control",
    id,
    className,
    onClick,
    disabled = false,
    onPreview,
    name,
    shows,
    pressed,
    ref,
    children,
  } = props;
  const preview = onPreview && {
    onMouseEnter: () => onPreview(true),
    onMouseLeave: () => onPreview(false),
    onFocus: () => onPreview(true),
    onBlur: () => onPreview(false),
  };
  return (
    <button
      type="button"
      id={id}
      ref={ref}
      className={[looks[kind], className].filter(Boolean).join(" ") || undefined}
      onClick={onClick}
      disabled={disabled}
      aria-label={name}
      aria-controls={shows?.id}
      aria-expanded={shows?.shown}
      aria-pressed={pressed}
      {...preview}
    >
      {children}
    </button>
  );
}
