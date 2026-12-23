import React, { useState } from 'react';
import { IS_STATIC, saveDownload } from '../transport';

interface ApiLinkProps {
  /** An address under /api. */
  to: string;
  className?: string;
  children: React.ReactNode;
}

/** Links to raw data. The static site has no server to link to, so it makes the file on the spot. */
export function ApiLink({ to, className = '', children }: ApiLinkProps) {
  const [state, setState] = useState<'ready' | 'working' | 'failed'>('ready');

  if (!IS_STATIC) {
    return (
      <a href={to} className={className} download={to.includes('.csv') || undefined}>
        {children}
      </a>
    );
  }

  const save = () => {
    if (state === 'working') return;
    setState('working');
    saveDownload(to).then(
      () => setState('ready'),
      () => setState('failed'),
    );
  };

  return (
    <>
      <button type="button" onClick={save} aria-disabled={state === 'working'} className={`cursor-pointer text-left ${className}`}>
        {children}
      </button>
      <span role="status" className="self-center text-[14px] text-[var(--ink-soft)]">
        {state === 'working' ? 'Making the file...' : state === 'failed' ? 'That did not work. Try again.' : ''}
      </span>
    </>
  );
}
