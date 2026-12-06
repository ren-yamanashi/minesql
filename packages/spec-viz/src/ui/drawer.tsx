import texts from "virtual:ui-texts";
import { Button } from "./button.tsx";
import { Decor } from "./decor.tsx";

interface DrawerProps {
  /** The id of the part the drawer shows over the page (the sidebar). */
  drawer: string;
  open: boolean;
}

/** The button that opens and closes the drawer, below the wide range only: three bars, named by what it does. */
export function DrawerToggle({ drawer, open, onToggle }: DrawerProps & { onToggle: () => void }) {
  return (
    <Button
      kind="plain"
      className="sidebar-toggle"
      onClick={onToggle}
      name={open ? texts.sidebar.close : texts.sidebar.open}
      shows={{ id: drawer, shown: open }}
    >
      <Decor className="sidebar-toggle-icon" />
    </Button>
  );
}

/**
 * The rest of the page while the drawer is open, which closes it when clicked. The keyboard closes the drawer with its
 * toggle, so the backdrop is not one of its stops.
 */
export function DrawerBackdrop({ onClose }: { onClose: () => void }) {
  return (
    <button
      type="button"
      className="sidebar-backdrop"
      tabIndex={-1}
      aria-label={texts.sidebar.close}
      onClick={onClose}
    />
  );
}
