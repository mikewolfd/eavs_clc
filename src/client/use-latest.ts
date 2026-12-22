import { useCallback, useRef } from 'react';

/**
 * Follows one request at a time. When a newer one starts, the older answer is dropped, so a slow
 * reply can't replace the page the reader has since moved to.
 */
export function useLatest() {
  const newest = useRef(0);
  return useCallback(<T,>(request: Promise<T>, done: (value: T) => void, failed: (message: string) => void) => {
    const mine = ++newest.current;
    request.then(
      (value) => {
        if (mine === newest.current) done(value);
      },
      (e) => {
        if (mine === newest.current) failed(e instanceof Error ? e.message : String(e));
      },
    );
  }, []);
}
