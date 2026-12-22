import { useEffect } from 'react';

export const SITE_NAME = 'Data and Democracy';
export const REPO_URL = 'https://github.com/mikewolfd/eavs_clc';
/** The public list of known reporting errors. GitHub opens it as an edit the reader can propose. */
export const ERRATA_EDIT_URL = `${REPO_URL}/edit/main/eavs/assets/upstream_errata.csv`;

/** Names the browser tab after the page. Pass null while the page is still loading. */
export function usePageTitle(title: string | null): void {
  useEffect(() => {
    if (title !== null) document.title = title ? `${title} · ${SITE_NAME}` : `${SITE_NAME}: what happened in your local elections?`;
  }, [title]);
}
