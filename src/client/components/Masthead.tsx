import { useEffect, useId, useRef, useState } from 'react';
import civicTechDcLogo from '../assets/civic-tech-dc.png';
import tealWolfLogo from '../assets/tealwolf.png';
import { useDismiss } from '../use-dismiss';
import { AI_PROMPT, CATALOG_JSON_URL, CATALOG_PAGE_URL } from '../site';

const CREDITS = [
  { role: 'Made by', name: 'Civic Tech DC', url: 'https://www.civictechdc.org/projects/data-and-democracy.html', logo: civicTechDcLogo },
  { role: 'Sponsored by', name: 'TealWolf Consulting', url: 'https://tealwolf.consulting/', logo: tealWolfLogo },
];

/** Who made and sponsored the site, set as the byline of its name. */
export function Byline() {
  return (
    <p className="dd-byline">
      {CREDITS.map((c) => (
        <a key={c.name} href={c.url} className="dd-byline-credit">
          <img src={c.logo} alt="" width={18} height={18} />
          <span>
            <span className="dd-byline-role">{c.role} </span>
            <span className="dd-byline-name">{c.name}</span>
          </span>
        </a>
      ))}
    </p>
  );
}

const ICONS = {
  open: 'M7 4H4v12h12v-3M10.5 4H16v5.5M16 4l-7 7',
  copy: 'M7 7V4h9v9h-3M4 7h9v9H4z',
  done: 'M4 10.5l4 4 8-9',
  search: 'M9 3.5a5.5 5.5 0 1 0 0 11a5.5 5.5 0 0 0 0-11M13 13l4 4',
  menu: 'M3 5.5h14M3 10h14M3 14.5h14',
  close: 'M4.5 4.5l11 11M15.5 4.5l-11 11',
};

export function Icon({ name }: { name: keyof typeof ICONS }) {
  return (
    <svg width="16" height="16" viewBox="0 0 20 20" fill="none" aria-hidden="true" className="shrink-0">
      <path d={ICONS[name]} stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

/** The two ways into the data behind the site: the catalog for people, and a prompt for AI assistants. */
export function CatalogLinks() {
  const panelId = useId();
  const [open, setOpen] = useState(false);
  const [copyResult, setCopyResult] = useState<'copied' | 'failed' | null>(null);
  const root = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const promptBox = useRef<HTMLTextAreaElement>(null);

  const copyPrompt = async () => {
    setCopyResult(null);
    try {
      await navigator.clipboard.writeText(AI_PROMPT);
      setCopyResult('copied');
    } catch {
      setCopyResult('failed');
    }
  };

  const openAndCopy = () => {
    setOpen(true);
    void copyPrompt();
  };

  const close = () => {
    setOpen(false);
    setCopyResult(null);
  };

  // The box may not be on the page yet when copying fails, so select its text after it is drawn.
  useEffect(() => {
    if (open && copyResult === 'failed') promptBox.current?.select();
  }, [open, copyResult]);

  useDismiss(open, close, root, button);

  // Once the button has scrolled away, the panel would only cover the menu.
  useEffect(() => {
    if (!open || !root.current) return;
    const observer = new IntersectionObserver((entries) => {
      if (entries.at(-1)?.isIntersecting === false) close();
    });
    observer.observe(root.current);
    return () => observer.disconnect();
  }, [open]);

  const message = {
    copied: 'Prompt copied. Paste it into an AI assistant that can open web links, and add your question at the end.',
    failed: 'Your browser blocked copying. The prompt is selected below, so you can copy it yourself.',
  };

  return (
    <div
      ref={root}
      className="dd-masthead-actions"
      onBlur={(e) => {
        if (e.relatedTarget && !e.currentTarget.contains(e.relatedTarget)) close();
      }}
    >
      <a href={CATALOG_PAGE_URL} className="dd-masthead-action">
        <Icon name="open" />
        DDK data catalog
      </a>
      <button
        ref={button}
        type="button"
        onClick={open ? close : openAndCopy}
        aria-expanded={open}
        aria-controls={panelId}
        className="dd-masthead-action"
      >
        <Icon name={copyResult === 'copied' ? 'done' : 'copy'} />
        Use with AI
      </button>

      {/* Always on the page, so that screen readers notice when the message appears. */}
      <span role="status" className="sr-only">
        {copyResult && message[copyResult]}
      </span>

      {open && (
        <div id={panelId} className="dd-prompt-panel">
          <div className="flex items-start gap-2 min-h-[44px]">
            {copyResult === 'copied' && (
              <span className="mt-0.5 inline-flex p-0.5 rounded-full bg-[var(--live-soft)] text-[var(--live-ink)]">
                <Icon name="done" />
              </span>
            )}
            <p aria-hidden="true" className="m-0 flex-1 text-[14px] font-medium text-[var(--ink)]">
              {copyResult && message[copyResult]}
            </p>
            <button
              type="button"
              aria-label="Close"
              onClick={() => {
                close();
                button.current?.focus();
              }}
              className="dd-icon-btn -mt-3 -mr-3"
            >
              <Icon name="close" />
            </button>
          </div>
          {/* The frame holds the padding, so that the prompt never shows half a line. */}
          <div className="dd-prompt-frame">
            <textarea ref={promptBox} aria-label="Prompt for an AI assistant" readOnly rows={8} value={AI_PROMPT} />
          </div>
          <div className="flex flex-wrap items-center gap-x-4">
            <button type="button" onClick={() => void copyPrompt()} className="dd-btn dd-btn-secondary">
              Copy again
            </button>
            <a
              href={CATALOG_JSON_URL}
              className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--blue)] underline underline-offset-4"
            >
              Open the catalog as JSON
            </a>
          </div>
          <p className="m-0 text-[13px] text-[var(--ink-muted)] text-balance">
            AI assistants make mistakes. Check an answer against the tables it names.
          </p>
        </div>
      )}
    </div>
  );
}
