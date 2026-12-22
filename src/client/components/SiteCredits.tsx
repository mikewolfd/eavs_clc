import { useRef, useState } from 'react';
import civicTechDcLogo from '../assets/civic-tech-dc.png';
import tealWolfLogo from '../assets/tealwolf.png';
import { AI_PROMPT, CATALOG_JSON_URL, CATALOG_PAGE_URL } from '../site';

const CREDITS = [
  { role: 'Made by', name: 'Civic Tech DC', url: 'https://www.civictechdc.org/', logo: civicTechDcLogo },
  { role: 'Sponsored by', name: 'TealWolf Consulting', url: 'https://tealwolf.consulting/', logo: tealWolfLogo },
];

/** Who made and sponsored the site, and the way into the data catalog for people and for AI assistants. */
export function SiteCredits() {
  const [open, setOpen] = useState(false);
  const [copyResult, setCopyResult] = useState<'copied' | 'failed' | null>(null);
  const openButton = useRef<HTMLButtonElement>(null);
  const promptBox = useRef<HTMLTextAreaElement>(null);

  const toggle = () => {
    setOpen((v) => !v);
    setCopyResult(null);
  };

  const copyPrompt = async () => {
    try {
      await navigator.clipboard.writeText(AI_PROMPT);
      setCopyResult('copied');
    } catch {
      promptBox.current?.select();
      setCopyResult('failed');
    }
  };

  return (
    <section
      aria-label="Credits and data catalog"
      className="bg-[var(--surface)] border-b border-[var(--line)]"
      onKeyDown={(e) => {
        if (e.key !== 'Escape' || !open) return;
        toggle();
        openButton.current?.focus();
      }}
    >
      <div className="dd-container flex items-center justify-between gap-x-3 py-1.5">
        <div className="flex flex-col sm:flex-row sm:items-center gap-x-6 min-w-0">
          {CREDITS.map((c) => (
            <a
              key={c.name}
              href={c.url}
              className="group inline-flex items-center gap-2 min-h-[44px] no-underline text-[var(--ink)]"
            >
              <img src={c.logo} alt="" width={36} height={36} className="w-9 h-9 object-contain shrink-0" />
              <span className="flex flex-col leading-tight">
                <span className="text-[12px] text-[var(--ink-muted)]">{c.role}</span>{' '}
                <span className="text-[14px] font-semibold group-hover:underline underline-offset-4">{c.name}</span>
              </span>
            </a>
          ))}
        </div>

        <div className="flex flex-col items-end shrink-0">
          <a
            href={CATALOG_PAGE_URL}
            className="inline-flex items-center min-h-[44px] sm:min-h-[30px] text-[14px] font-medium text-[var(--blue)] underline underline-offset-4"
          >
            DDK data catalog
          </a>
          <button
            ref={openButton}
            type="button"
            onClick={toggle}
            aria-expanded={open}
            aria-controls="ai-prompt-panel"
            className="dd-btn dd-btn-secondary sm:!min-h-[32px] !px-3"
          >
            Use with AI
          </button>
        </div>
      </div>

      {open && (
        <div id="ai-prompt-panel" className="border-t border-[var(--line)] bg-[var(--paper-sunk)] py-4">
          <div className="dd-container flex flex-col gap-3">
            <label htmlFor="ai-prompt" className="text-[15px] font-medium max-w-[75ch]">
              Paste this into an AI assistant that can open web links, then add your question at the end.
            </label>
            <textarea
              id="ai-prompt"
              ref={promptBox}
              readOnly
              rows={13}
              value={AI_PROMPT}
              className="dd-input w-full !h-auto py-2.5 text-[14px] leading-normal resize-y"
            />
            <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
              <button type="button" onClick={copyPrompt} className="dd-btn dd-btn-primary">
                Copy the prompt
              </button>
              <span role="status" className="text-[14px] text-[var(--ink-soft)] empty:hidden">
                {copyResult === 'copied' && 'Copied'}
                {copyResult === 'failed' && 'Your browser blocked copying. The prompt is selected, so you can copy it yourself.'}
              </span>
              <a
                href={CATALOG_JSON_URL}
                className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--blue)] underline underline-offset-4"
              >
                Open the catalog as JSON
              </a>
            </div>
            <p className="m-0 text-[14px] text-[var(--ink-soft)] max-w-[75ch]">
              AI assistants make mistakes. Check an answer against the tables it names before you rely on it.
            </p>
          </div>
        </div>
      )}
    </section>
  );
}
