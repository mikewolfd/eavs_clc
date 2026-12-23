import React, { useEffect, useRef, useState } from 'react';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { SITE_NAME } from '../site';
import { useDismiss } from '../use-dismiss';
import { Byline, CatalogLinks, Icon } from './Masthead';

function BrandMark() {
  return (
    <svg
      width="26"
      height="24"
      viewBox="0 0 26 24"
      fill="none"
      aria-hidden="true"
      className="shrink-0"
    >
      <rect x="1" y="12" width="6" height="11" rx="1" fill="#16181d" />
      <rect x="10" y="7" width="6" height="16" rx="1" fill="#1d4ed8" />
      <rect x="19" y="2" width="6" height="21" rx="1" fill="#c2410c" />
    </svg>
  );
}

const NAV_ITEMS = [
  { label: 'Findings', to: '/findings', match: /^\/findings/ },
  { label: 'Topics', to: '/topics', match: /^\/(topics|questions)/ },
  { label: 'Places', to: '/places', match: /^\/places/ },
  { label: 'Data', to: '/data', match: /^\/(data|explore)/ },
  { label: 'How we know', to: '/how-we-know', match: /^\/how-we-know/ },
];

const WAIT_TIMES_ITEM = { label: 'Live wait times', to: '/wait-times', match: /^\/wait-times/ };

const FOOTER_LINKS = [
  { label: 'How we know', to: '/how-we-know' },
  { label: 'Data library', to: '/data' },
  { label: 'Live wait times', to: '/wait-times' },
  { label: 'API', to: '/how-we-know#api' },
  { label: 'Cite this site', to: '/how-we-know#cite' },
  { label: 'About us', to: '/how-we-know#about' },
];

export function SiteLayout({ children }: { children: React.ReactNode }) {
  const location = useLocation();
  const navigate = useNavigate();
  const [drawer, setDrawer] = useState<'search' | 'menu' | null>(null);
  const bar = useRef<HTMLDivElement>(null);
  const searchButton = useRef<HTMLButtonElement>(null);
  const menuButton = useRef<HTMLButtonElement>(null);
  const closeDrawer = () => setDrawer(null);
  useDismiss(drawer !== null, closeDrawer, bar, drawer === 'search' ? searchButton : menuButton);
  // Also after the browser's Back button.
  useEffect(() => setDrawer(null), [location]);

  const masthead = useRef<HTMLDivElement>(null);
  const credits = useRef<HTMLDivElement>(null);
  const [nameInView, setNameInView] = useState(true);
  const [creditsInView, setCreditsInView] = useState(true);
  const [searchText, setSearchText] = useState('');

  // On wide screens the site's mark takes the empty place beside the menu once the name has scrolled away.
  // On phones the bar gets a bottom edge once the credits have scrolled under it.
  useEffect(() => {
    const nameObserver = new IntersectionObserver((entries) => setNameInView(entries.at(-1)?.isIntersecting ?? true));
    const creditsObserver = new IntersectionObserver(
      (entries) => setCreditsInView(entries.at(-1)?.isIntersecting ?? true),
      // The bar covers the top 60px of the screen.
      { rootMargin: '-60px 0px 0px 0px' },
    );
    if (masthead.current) nameObserver.observe(masthead.current);
    if (credits.current) creditsObserver.observe(credits.current);
    return () => {
      nameObserver.disconnect();
      creditsObserver.disconnect();
    };
  }, []);

  const handleHeaderSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = searchText.trim();
    closeDrawer();
    navigate(trimmed ? `/search?q=${encodeURIComponent(trimmed)}` : '/search');
  };

  return (
    <div className="min-h-screen flex flex-col">
      <a href="#main-content" className="skip-link">
        Skip to main content
      </a>

      <header className="contents">
        <div ref={masthead} className="hidden lg:block">
          <div className="dd-container flex items-start justify-between gap-6 pt-6 pb-2">
            <div>
              <Link to="/" className="inline-flex items-center gap-2.5 min-h-[36px] no-underline text-[var(--ink)]">
                <BrandMark />
                <span className="font-serif text-[28px] font-semibold tracking-tight leading-none">{SITE_NAME}</span>
              </Link>
              <div className="pl-9">
                <Byline />
              </div>
            </div>
            <CatalogLinks />
          </div>
        </div>

        <div
          ref={bar}
          onBlur={(e) => {
            if (e.relatedTarget && !e.currentTarget.contains(e.relatedTarget)) closeDrawer();
          }}
          className={`bg-[var(--paper)] border-b sticky top-0 z-40 transition-colors lg:border-[var(--line)] ${
            creditsInView && !drawer ? 'border-transparent' : 'border-[var(--line)]'
          }`}
        >
          <div className="dd-container flex items-center justify-between gap-2 lg:gap-0 min-h-[var(--header-height)]">
            <Link
              to="/"
              className="lg:hidden inline-flex items-center gap-2.5 min-w-0 min-h-[44px] no-underline text-[var(--ink)]"
              onClick={closeDrawer}
            >
              <BrandMark />
              <span className="font-serif text-[clamp(17px,5.3vw,21px)] font-semibold tracking-tight leading-none min-w-0">
                {SITE_NAME}
              </span>
            </Link>
            <Link
              to="/"
              aria-label={`${SITE_NAME}, home`}
              className={`hidden lg:inline-flex items-center min-h-[44px] transition-opacity ${nameInView ? 'invisible opacity-0' : ''}`}
            >
              <BrandMark />
            </Link>

            <nav aria-label="Main navigation" className="hidden lg:flex flex-1 self-stretch gap-1">
              {NAV_ITEMS.map((item) => {
                const active = item.match.test(location.pathname);
                return (
                  <Link
                    key={item.to}
                    to={item.to}
                    className="dd-nav-link"
                    aria-current={active ? 'page' : undefined}
                  >
                    {item.label}
                  </Link>
                );
              })}
            </nav>

            {/* On wide screens Search sits right under the data links, in the same column. */}
            <div className="flex items-center shrink-0 -mr-3 lg:mr-0 lg:min-w-[var(--masthead-actions-width)]">
              <button
                ref={searchButton}
                type="button"
                onClick={() => setDrawer(drawer === 'search' ? null : 'search')}
                aria-expanded={drawer === 'search'}
                aria-controls="header-search-bar"
                className="dd-icon-btn dd-search-btn"
              >
                <Icon name="search" />
                <span className="max-lg:sr-only">Search</span>
              </button>

              <button
                ref={menuButton}
                type="button"
                onClick={() => setDrawer(drawer === 'menu' ? null : 'menu')}
                aria-expanded={drawer === 'menu'}
                aria-controls="mobile-nav-drawer"
                className="lg:hidden dd-icon-btn"
                aria-label={drawer === 'menu' ? 'Close menu' : 'Open menu'}
              >
                <Icon name={drawer === 'menu' ? 'close' : 'menu'} />
              </button>
            </div>
          </div>

          {drawer === 'search' && (
            <div id="header-search-bar" className="dd-drawer py-4">
              <div className="dd-container">
                <form onSubmit={handleHeaderSearch} role="search" className="flex gap-2 max-w-2xl lg:ml-9">
                  <label htmlFor="header-search-input" className="sr-only">
                    Search a county, state or topic
                  </label>
                  <input
                    id="header-search-input"
                    type="search"
                    value={searchText}
                    onChange={(e) => setSearchText(e.target.value)}
                    placeholder="County, state or topic"
                    className="dd-input flex-1 min-w-0"
                    autoFocus
                  />
                  <button type="submit" className="dd-btn dd-btn-primary">
                    Search
                  </button>
                </form>
              </div>
            </div>
          )}

          {drawer === 'menu' && (
            <nav id="mobile-nav-drawer" aria-label="Mobile navigation" className="lg:hidden dd-drawer pb-2">
              <div className="dd-container flex flex-col">
                {[...NAV_ITEMS, WAIT_TIMES_ITEM].map((item) => (
                  <Link
                    key={item.to}
                    to={item.to}
                    className="dd-drawer-link"
                    aria-current={item.match.test(location.pathname) ? 'page' : undefined}
                    onClick={closeDrawer}
                  >
                    {item.label}
                  </Link>
                ))}
              </div>
            </nav>
          )}
        </div>

        {/* On phones and tablets this scrolls away, so that only the name, search and menu stay. */}
        <div ref={credits} className="lg:hidden border-b border-[var(--line)]">
          <div className="dd-container relative flex flex-wrap items-center justify-between gap-x-3 pb-2">
            {/* With enlarged text the data links move under the credits. */}
            <div className="flex-1 basis-[120px]">
              <Byline />
            </div>
            <CatalogLinks />
          </div>
        </div>
      </header>

      <main id="main-content" className="flex-1">
        {children}
      </main>

      <footer className="bg-[var(--paper-sunk)] border-t border-[var(--line)] mt-16 py-10">
        <div className="dd-container flex flex-col gap-6">
          <div className="flex flex-col md:flex-row md:items-start md:justify-between gap-6">
            <div className="max-w-[68ch]">
              <div className="flex items-center gap-2.5 mb-3">
                <BrandMark />
                <span className="font-serif text-[18px] font-semibold text-[var(--ink)]">
                  Data and Democracy
                </span>
              </div>
              <p className="text-[14px] text-[var(--ink-soft)] m-0">
                Sources include the U.S. Election Assistance Commission's Election Administration and
                Voting Survey, state election offices, the U.S. Postal Service, the Census Bureau, court
                records and county budgets. Every page lists its own.{' '}
                <Link to="/how-we-know#mistakes" className="text-[var(--blue)] underline font-medium">
                  Found a mistake? Tell us.
                </Link>
              </p>
            </div>

            <nav aria-label="Footer navigation" className="flex flex-wrap gap-x-5 gap-y-1">
              {FOOTER_LINKS.map((l) => (
                <Link
                  key={l.to}
                  to={l.to}
                  className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline"
                >
                  {l.label}
                </Link>
              ))}
            </nav>
          </div>

          <div className="border-t border-[var(--line)] pt-4 flex flex-wrap items-center justify-between gap-2 text-[12px] font-mono-data text-[var(--ink-muted)]">
            <span>We never count a blank as zero.</span>
          </div>
        </div>
      </footer>
    </div>
  );
}
