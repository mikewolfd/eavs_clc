import React, { useEffect, useState } from 'react';
import { useIsWorking } from '../transport';

const SHOW_AFTER_MS = 400;

/** Tells the reader the page is still busy. Quick answers never show it. */
export function WorkingNotice() {
  const isWorking = useIsWorking();
  const [show, setShow] = useState(false);

  useEffect(() => {
    if (!isWorking) {
      setShow(false);
      return;
    }
    const timer = window.setTimeout(() => setShow(true), SHOW_AFTER_MS);
    return () => window.clearTimeout(timer);
  }, [isWorking]);

  return (
    <div role="status" className="fixed inset-x-0 bottom-4 z-50 flex justify-center px-4 pointer-events-none">
      {show && (
        <p className="m-0 px-4 py-3 rounded-[6px] bg-[var(--ink)] text-[var(--paper)] text-[15px] font-medium shadow-lg">
          Getting the records. The first time takes a few seconds.
        </p>
      )}
    </div>
  );
}
