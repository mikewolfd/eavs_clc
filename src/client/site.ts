import { useEffect } from 'react';

export const SITE_NAME = 'Data and Democracy';
export const REPO_URL = 'https://github.com/mikewolfd/eavs_clc';
/** The public list of known reporting errors. GitHub opens it as an edit the reader can propose. */
export const ERRATA_EDIT_URL = `${REPO_URL}/edit/main/eavs/assets/upstream_errata.csv`;

/** Where readers send mistakes they find. The only place this address is written. */
export const CONTACT_EMAIL = 'mdeeb@civictechdc.org';

/** Names the browser tab after the page. Pass null while the page is still loading. */
export function usePageTitle(title: string | null): void {
  useEffect(() => {
    if (title !== null) document.title = title ? `${title} · ${SITE_NAME}` : `${SITE_NAME}: what happened in your local elections?`;
  }, [title]);
}

/** The catalog of every table behind the site, as a page for people. */
export const CATALOG_PAGE_URL = 'https://ddk.spicygov.ai/?catalog=eavs-clc';
/** The same catalog as JSON, in the shorter form meant for AI assistants. */
export const CATALOG_JSON_URL = 'https://ddk.spicygov.ai/api/catalogs/eavs-clc?compact=1';

/** What a reader pastes into their own AI assistant, followed by their question. */
export const AI_PROMPT = `Use the Data and Democracy catalog to answer my question about how U.S. elections were run:
${CATALOG_JSON_URL}

It is a large JSON file, so download it and read it with code if you can.
- catalog.datasets describes each table. Read contract.description.limitations first, where a table has it.
- catalog.representations has the address of each table's Parquet file in "location". The table's alias is part of the "id". A few give no file, and those can't be downloaded.
- For column definitions, open the same address without ?compact=1.
- Start with the tables whose alias begins with "mart-". If a download is refused, try again with curl.

Treat a blank as not reported, never as zero. Name the tables you used and what they leave out. If you can't open a file, say so instead of guessing.

My question: `;
