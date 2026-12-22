import React, { useState } from 'react';
import { Link, useLocation, useNavigate } from 'react-router-dom';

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
  { label: 'Questions', to: '/questions', match: /^\/questions/ },
  { label: 'Places', to: '/places', match: /^\/places/ },
  { label: 'Explore the data', to: '/explore', match: /^\/explore/ },
  { label: 'How we know', to: '/how-we-know', match: /^\/how-we-know/ },
];

export function SiteLayout({ children }: { children: React.ReactNode }) {
  const location = useLocation();
  const navigate = useNavigate();
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [searchText, setSearchText] = useState('');

  const handleHeaderSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = searchText.trim();
    setSearchOpen(false);
    setMobileMenuOpen(false);
    navigate(trimmed ? `/search?q=${encodeURIComponent(trimmed)}` : '/search');
  };

  return (
    <div className="min-h-screen flex flex-col">
      <a href="#main-content" className="skip-link">
        Skip to main content
      </a>

      <header className="bg-[var(--paper)] border-b border-[var(--line)] sticky top-0 z-40">
        <div className="dd-container flex items-center justify-between gap-4 min-h-[68px]">
          <Link
            to="/"
            className="inline-flex items-center gap-2.5 min-h-[44px] no-underline text-[var(--ink)]"
            onClick={() => setMobileMenuOpen(false)}
          >
            <BrandMark />
            <span className="font-serif text-[20px] font-semibold tracking-tight leading-none">
              Data and Democracy
            </span>
          </Link>

          <nav aria-label="Main navigation" className="hidden lg:flex items-center gap-1">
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

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setSearchOpen((v) => !v)}
              aria-expanded={searchOpen}
              aria-controls="header-search-bar"
              className="dd-btn dd-btn-secondary !px-3.5"
            >
              <svg width="16" height="16" viewBox="0 0 20 20" fill="none" aria-hidden="true">
                <circle cx="9" cy="9" r="6.5" stroke="currentColor" strokeWidth="1.8" />
                <path d="M14 14L18 18" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
              </svg>
              <span>Search</span>
            </button>

            <button
              type="button"
              onClick={() => setMobileMenuOpen((v) => !v)}
              aria-expanded={mobileMenuOpen}
              aria-controls="mobile-nav-drawer"
              className="lg:hidden dd-btn dd-btn-secondary !px-3"
              aria-label={mobileMenuOpen ? 'Close menu' : 'Open menu'}
            >
              <svg width="18" height="18" viewBox="0 0 20 20" fill="none" aria-hidden="true">
                {mobileMenuOpen ? (
                  <path d="M4 4L16 16M16 4L4 16" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
                ) : (
                  <path d="M3 5H17M3 10H17M3 15H17" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
                )}
              </svg>
              <span className="text-[14px]">Menu</span>
            </button>
          </div>
        </div>

        {searchOpen && (
          <div id="header-search-bar" className="border-t border-[var(--line)] bg-[var(--paper-sunk)] py-3">
            <div className="dd-container">
              <form onSubmit={handleHeaderSearch} role="search" className="flex flex-wrap sm:flex-nowrap gap-2 max-w-2xl">
                <label htmlFor="header-search-input" className="sr-only">
                  Search for a county, state, finding, or election term
                </label>
                <input
                  id="header-search-input"
                  type="search"
                  value={searchText}
                  onChange={(e) => setSearchText(e.target.value)}
                  placeholder="Try a county, state, or term like Maricopa, ERIC, ballot cure, or DRE..."
                  className="dd-input flex-1 min-w-[200px]"
                  autoFocus
                />
                <button type="submit" className="dd-btn dd-btn-primary">
                  Search
                </button>
              </form>
            </div>
          </div>
        )}

        {mobileMenuOpen && (
          <nav
            id="mobile-nav-drawer"
            aria-label="Mobile navigation"
            className="lg:hidden border-t border-[var(--line)] bg-[var(--paper)] py-2"
          >
            <div className="dd-container flex flex-col">
              {NAV_ITEMS.map((item) => {
                const active = item.match.test(location.pathname);
                return (
                  <Link
                    key={item.to}
                    to={item.to}
                    className="dd-nav-link border-b border-[var(--line)] last:border-b-0"
                    aria-current={active ? 'page' : undefined}
                    onClick={() => setMobileMenuOpen(false)}
                  >
                    {item.label}
                  </Link>
                );
              })}
              <Link
                to="/wait-times"
                className="dd-nav-link"
                aria-current={location.pathname === '/wait-times' ? 'page' : undefined}
                onClick={() => setMobileMenuOpen(false)}
              >
                Live wait times
              </Link>
            </div>
          </nav>
        )}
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
                Main source: the Election Administration and Voting Survey, 2004 to 2024, from the
                U.S. Election Assistance Commission, plus census, court and voting equipment records.{' '}
                <Link to="/how-we-know#errata" className="text-[var(--blue)] underline font-medium">
                  Found a mistake? Tell us.
                </Link>
              </p>
            </div>

            <nav aria-label="Footer navigation" className="flex flex-wrap gap-x-5 gap-y-1">
              <Link to="/findings" className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline">
                Findings
              </Link>
              <Link to="/questions" className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline">
                Questions
              </Link>
              <Link to="/places" className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline">
                Places
              </Link>
              <Link to="/explore" className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline">
                Explore the data
              </Link>
              <Link to="/wait-times" className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline">
                Live wait times
              </Link>
              <Link to="/how-we-know" className="inline-flex items-center min-h-[44px] text-[14px] text-[var(--ink-soft)] hover:text-[var(--ink)] underline-offset-4 hover:underline">
                How we know
              </Link>
            </nav>
          </div>

          <div className="border-t border-[var(--line)] pt-4 flex flex-wrap items-center justify-between gap-2 text-[12px] font-mono-data text-[var(--ink-muted)]">
            <span>Public records served live from the EAVS-CLC Data Catalog. Blank is never zero.</span>
            <span>Plain-language election data · WCAG 2.1 AA</span>
          </div>
        </div>
      </footer>
    </div>
  );
}
