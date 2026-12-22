import React from 'react';
import { Link } from 'react-router-dom';
import { usePageTitle } from '../site';

export function NotFoundPage() {
  usePageTitle('Page not found');
  return (
    <div className="dd-container py-16">
      <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0 mb-3">We can't find that page</h1>
      <p className="text-[17px] text-[var(--ink-soft)] m-0 mb-6 max-w-[60ch]">
        The address may have a typo, or the page may have moved.
      </p>
      <div className="flex flex-wrap gap-3">
        <Link to="/places" className="dd-btn dd-btn-primary">
          Find your county
        </Link>
        <Link to="/findings" className="dd-btn dd-btn-secondary">
          See all findings
        </Link>
        <Link to="/" className="dd-btn dd-btn-secondary">
          Go to the home page
        </Link>
      </div>
    </div>
  );
}
