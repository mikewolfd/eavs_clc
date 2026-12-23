# Accessibility and UX audit: site concept and design system

Dec 20, 2026 · @Michael Deeb

## Summary

Both designs already pass the automated WCAG 2.1 AA checks for colour contrast, labels, button names and page language. The real gaps were zoom and narrow screens, the keyboard focus ring, text under 12px, form field borders and a few page-structure items. Those are fixed in the [concept canvas](https://claude.ai/artifact/NUivjoRB8t38hv12mwks6q) and the [design system](https://claude.ai/artifact/7sCwd5pL4szmkYP9m8uUYo). A second round fixed every remaining finding, including the tile map.

How it was checked: every artboard (19) and every component preview (44) was rendered in Chromium at its frame width and run through axe-core (WCAG 2.0, 2.1 and 2.2 A and AA rules). Each page was also tabbed through by keyboard, reflowed at 320px wide (the same as 400% zoom on a laptop), and scanned for text under 12px and click targets under 44px. Limits: only the default view of each page was tested (not the open “Show the numbers” state or other tabs), the data is placeholders, and no screen reader was used.

## Fixed in the artifacts

| Severity | Issue | WCAG | Where | What changed |
| --- | --- | --- | --- | --- |
| High | Pages scrolled sideways at 320px wide, so people who zoom in had to scroll both ways | 1.4.10 Reflow | Home, How we know, Explore, State, Search, Poll workers, Wait times | Card grids now shrink to one column; the State and Wait times layouts wrap; data tables scroll inside a labelled, keyboard-focusable box. All 12 site pages now fit at 320px |
| High | Focus ring was the browser’s thin default, easy to lose, worst on dark panels. The design system had a ring token the canvas never used | 2.4.7 Focus visible | All 17 site artboards | Added the system’s double ring (paper inside, blue outside), which shows on light and dark backgrounds |
| High | Year pickers and the state filter had a #D9D5CA border, 1.3 to 1 against the page, so the field edge was hard to see | 1.4.11 Non-text contrast | Search, Laws and court cases | Border is now ink-muted #5B5F68 (6 to 1), matching Explore |
| Medium | Text at 10 to 11px in tags, chips, chart labels and axis years | Readability | About 10 artboards; tag token and 5 component rules | Raised to 12px. Tag type style is now 12px in tokens.css and tokens.json |
| Medium | Header menu links were 33px tall, under the system’s own 44px touch minimum | 2.5.5 (AAA), own token | All desktop artboards | Links are now 44px tall |
| Medium | Home and three phone pages had no main landmark; Search had no h1 | 1.3.1, best practice | Home, phone home, phone county, phone wait times, Search | Added main; Search gets a visually hidden “Search results” h1 |
| Low | The “#” mark on “Show the numbers” was read aloud as “number sign” | 1.1.1 | Finding, Pattern, State, Place, phone pages | Hidden from screen readers |
| Low | Explore checkboxes were 13px | Target size | Explore | Now 18px |
| Low | The “Leads” tab is insider jargon; the rest of the site says “What stands out” | Plain language | Question pages, Tabs component, structure notes | Renamed to “What stands out” |

The design system README’s Accessibility section now lists these rules: 12px minimum text, 44px targets, field borders at 3 to 1, reflow at 320px with the grid pattern to use, one h1 and one main per page, and how tabs must behave.

## Fixed in round 2

Every remaining finding is now fixed in both artifacts. A second run of the same checks found no axe issues on any artboard or component, and all 14 site and reference boards fit at 320px.

| Severity | Issue | WCAG | What changed |
| --- | --- | --- | --- |
| High | The state tile map invited “Select a state” but couldn’t be reached by keyboard or screen reader | 2.1.1, 1.3.1 | Each state is now a link named in full (“Arizona: many places stand out”). A “Show as a list” button swaps the map for a text list of the same data. Tile codes are 12px. Same change on the TileMap component |
| Medium | Colour alone carried meaning on the maps | 1.4.1, 1.4.11 | Tile map: first step darkened, top step gets an ink outline, and the list view gives the data in words. County grid: ↑ and ↓ beside the colour, a darker dashed edge for “not reported”, and a full spoken name per square |
| Medium | Tabs announced a pattern they didn’t follow | 4.1.2 | Question-page tabs now have ids, aria-controls, a labelled tab panel, one tab in the tab order, and arrow, Home and End keys. Explore’s chart, map and table switch became pressed buttons, since it doesn’t swap panels |
| Medium | Charts had no readable values | 1.1.1 | “Show the numbers” now adds a captioned table of each chart’s values on the finding and pattern pages, desktop and phone |
| Low | Lines of 110 to 130 characters | 1.4.8 | Body paragraphs stop at 75 characters a line |
| Low | Footer links about 21px tall | 2.5.8 | Padded to 44px, in the canvas and the SiteFooter component |
| UX | “Ask a narrower question” chips opened the analyst workspace | None | They now open matching findings; a separate link offers Explore the data |
| UX | Phone chart labels at 11px | Readability | 12px |
| Low | Site map and Words and voice boards didn’t fit narrow screens | 1.4.10 | They now reflow; the word list scrolls inside a labelled box |

The design system README’s Accessibility section now spells out the tab pattern, the map-plus-list rule and the chart-values rule.

## What already works

- Contrast: every text colour passes 4.5 to 1 on its background, including orange on paper (4.7) and muted text on the dark panels (9.5). No axe contrast failures on any page or component.
- Heading order is clean everywhere: one h1, then h2 and h3 with no skipped levels. Headings as the reader’s questions make the outline easy to scan with a screen reader.
- Status chips always say their meaning in words (“AGREES”, “NO DATA”, “HIGHER THAN MOST”), so they don’t rely on colour.
- The search fields have labels, the current menu item is marked, and “Show the numbers” says whether it is open.
- Body text is 15 to 19px with 1.5 or more line spacing, and each finding page has a short glossary of its own terms.
