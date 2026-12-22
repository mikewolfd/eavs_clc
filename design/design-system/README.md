# Data and Democracy

A public website about how U.S. elections were run, built on 20 years of official records (the federal Election Administration and Voting Survey, 2004–2024, plus state, postal, census, court and voting equipment records). It answers "What happened in your local elections?" — not who won, but whether ballots were counted, who stayed on the voter list, and whether polls had enough staff.

This system holds the site's tokens, its 43 components and the rules for its words. It was built from the concept canvas ("Election data site concept", 19 artboards) and every value here is one the canvas uses.

## Who it's for

Two audiences read the same page.

- **Residents** who don't know the jargon and want to reach what they care about: their county, their mail ballot, their state.
- **Critics and policy readers** — reporters, lawyers, researchers, election officials — who will check every number and every word.

There is one version of every page, written plainly enough for the first group and carefully enough for the second. Exact numbers sit behind **Show the numbers**, never behind a separate "expert mode".

## Principles

1. **Ask in the reader's words. Answer in ours.** Headings are the questions a reader would ask ("How sure are we?"). Findings are plain statements that answer them, never questions. Tools keep plain labels (Export, Years).
2. **Agreement, not alarm.** Findings are ranked by how many separate records point the same way ("4 of 5 checks agree"), not by the most shocking number.
3. **Say what we know, how sure we are, and what we can't tell.** Every finding has "How sure are we?" and "What don't we know?". Neither is ever cut for space.
4. **Describe what happened, not why.** "After", "where", "the same year". Never "because", "caused" or "led to" unless a study shows it.
5. **Every comparison names what it's compared with.** "Higher than similar counties", never just "high".
6. **Blank is not zero.** Missing answers lower the reporting score; they are never counted as zero in a rate.

## Visual foundations

**Paper, ink and two signal colours.** Pages sit on `--paper` (#F6F4EE) with `--ink` text. Cards are `--surface` with a `--line` hairline border and `--radius-lg` corners. There are no shadows: elevation comes from borders. Dark bands (`--night`) hold the home page's top findings, question page heroes and the "What can I do?" panel.

**Orange and blue mean something, every time.** `--orange` is the local high point: one place stands out, higher than most. `--blue` is the wider view: seen across states, lower than most, links, and the band where most similar places fall. Never use them as decoration, and never for buttons. They differ in lightness as well as hue, so they hold up for colour-blind readers and in greyscale; red/green is never used for meaning. `--live` green appears only as the live dot on election-day wait times.

**Three typefaces, three jobs.** Source Serif 4 (`--font-serif`) for headings and finding titles: it reads as considered and editorial. Inter (`--font-sans`) for everything people read and click. IBM Plex Mono (`--font-mono`) for data: eyebrows, tags, exact numbers, scores, API paths. All three load from Google Fonts.

**Layout.** Content is at most `--content-max` (1240px) wide with `--space-6` side padding. Running text stops at `--reading-max` (760px). Finding, county and question pages use a main column plus a `--sidebar` (300px) right column. Phones are one column at 390px with 16px side padding. Anything tappable is at least `--touch-min` (44px) tall.

**Spacing** runs on a 4px base: `--space-1` 4 through `--space-8` 64. Card padding is `--space-5` (24) on desktop and `--space-4` (16) on phone.

**Charts.** Line charts use `--orange` for the place in question and a `--blue-soft` band for where most similar places fall. Before/after charts mark the change with a dashed ink rule and label it in words. Every chart without real values says "Shape only; values pending." Small multiples carry a mono tag under each (FELL AFTER CHANGE / ROSE INSTEAD / NO RULE CHANGE).

## Iconography

Almost none. The site uses the three-bar logo mark (ink, blue, orange bars rising left to right), a search magnifier, a menu icon, a back chevron and arrows (→, ›). All are inline SVG drawn with token colours, 18–26px. Don't add an icon set: words do the work, and icons invite readers to guess.

## Accessibility

- Text meets 4.5:1 on its intended ground (see each colour's usage note). `--ink-muted` is the lightest text colour; `--line` is decorative only.
- Orange text is allowed on `--paper` and `--surface`, not on `--paper-sunk` (use `--orange-deep`).
- Keyboard focus is `--focus-ring` on every control.
- Colour never carries meaning alone: chips and checks always include their words.
- Disclosures use `aria-expanded`; the current menu item uses `aria-current="page"`.
- No text below 12px, including tags, chart labels, axis years and tile-map state codes.
- Every control a finger or mouse hits is at least `--touch-min` (44px) tall, including header menu links.
- Form field borders use `--ink` or `--ink-muted` (3:1 or better), never `--line`.
- Pages reflow at 320px wide with no sideways scrolling. Grids use `minmax(min(Npx, 100%), 1fr)`, never a bare fixed `minmax(Npx, 1fr)` or fixed column widths. Only data tables may scroll sideways, inside a focusable box with a name (`tabindex="0" role="region" aria-label`).
- Every page has one `<h1>` and one `<main>`. Search results get a visually hidden h1.
- Tabs follow the full tab pattern: `role="tablist"`, each tab with an `id`, `aria-controls` and `aria-selected`, only the selected tab in the tab order (`tabindex="0"`, others `-1`), arrow keys and Home/End move between tabs, and the content sits in a `role="tabpanel"` labelled by its tab. A view switch that doesn't swap a panel (Explore's chart, map and table) uses buttons with `aria-pressed`.
- Maps are never the only way in. Each state tile is a link named with the full state name and its level ("Arizona: many places stand out"), and a "Show as a list" button gives the same data as text (`.dd-maplist`). The top step also carries an ink outline, and county squares add ↑ or ↓ beside colour.
- Every chart has its values in a table under "Show the numbers", with a caption.
- Reading text stops at 75 characters a line (`main p { max-width: 75ch }`). Footer links are padded to 44px tall.

## Placeholders

Until real data is wired in, every figure is a bracketed placeholder: [N], [RATE], [COUNTY], [ST], [YEAR], [CASE NAME]. Never fill one with an invented number or a real place or case name.

## Questions to settle before building

- Do we keep a dark theme out of scope? (This system has one theme, Paper, with night bands inside it.)
- Should the agreement score show its five sources by name on cards, or only on the finding page?
