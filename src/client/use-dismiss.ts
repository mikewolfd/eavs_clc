import { useEffect, useRef, type RefObject } from 'react';

/** Closes an open panel when the reader presses outside it, or presses Escape. Escape puts them back on its button. */
export function useDismiss(
  open: boolean,
  close: () => void,
  area: RefObject<HTMLElement | null>,
  button: RefObject<HTMLElement | null>,
): void {
  const latestClose = useRef(close);
  latestClose.current = close;

  useEffect(() => {
    if (!open) return;
    const onPress = (e: PointerEvent) => {
      if (!area.current?.contains(e.target as Node)) latestClose.current();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      latestClose.current();
      button.current?.focus();
    };
    document.addEventListener('pointerdown', onPress);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('pointerdown', onPress);
      document.removeEventListener('keydown', onKey);
    };
  }, [open, area, button]);
}
