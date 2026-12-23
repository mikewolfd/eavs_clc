# Site structure

Every page is one of four linked objects, so readers can walk sideways instead of back to a menu.

| Object | What it is | Always links to |
|---|---|---|
| **Finding** | One thing worth a closer look, ranked by how many checks agree. Either "one place stands out" or "seen across states". | its places, its question, its measures, its sources |
| **Question** | A big question, such as "Did mail ballots count?", that gathers findings, measures, laws and places. | findings, measures, laws and court cases |
| **Place** | The nation, a state or a county, compared with similar places and with its own past. | findings here, similar places, reporting score, live wait times |
| **Measure** | One defined number, such as the mail ballot rejection rate, with its formula, coverage and caveats. | Explore, questions, sources |

## Pages

- **Home** — "What happened in your local elections?": search, four shortcuts (Check my county · Will my mail ballot count? · What stands out in my state · Get the data), top findings, six questions, reporting score teaser.
- **Findings** — finding pages of both kinds; the findings feed.
- **Questions** — six question pages (mail ballots, voter list removals, provisional ballots, military and overseas, poll workers and machines, missing data), each with What stands out, Measures, Laws and court cases, About.
- **Places** — national map, state page, county page, compare places, live wait times on election day.
- **Explore the data** — workspace (filters, chart / map / table), comparison groups, saved views, export and API.
- **How we know** — how findings are ranked, measure glossary, sources, known data problems.
- **Search** — best match, then Places / Findings / Questions / Measures; understands officials' words.

## Two main paths

- **A resident:** search my county → county page → a finding here → what I can do → follow this place.
- **A policy reader:** a question → seen across states → Show the numbers → Explore the measure → compare similar places → export and cite.

## Which components each page uses

Every page is built only from this system's components.

| Page | Components |
|---|---|
| Home | SiteHeader, SearchBar, ShortcutTile, FindingCard (night), ChecksAgree, QuestionCard, ReportingBars, Button, SiteFooter |
| Finding: one place stands out | Breadcrumb, KindTag, ShowNumbers, BandChart, CheckList, UnknownsBox, ActionPanel, Glossary, DownloadGroup, WhereNext |
| Finding: seen across states | Breadcrumb, KindTag, ShowNumbers, BeforeAfterChart, StateMultiple, ExplainPanel, UnknownsBox, Button |
| Question page | Breadcrumb, KeyNumbers, Tabs, LeadRow, TileMap, MeasureRow, TimelineEntry |
| Poll workers and machines | the question page set, plus ShareBars |
| Laws and court cases | Breadcrumb, YearPicker (filter pills), TimelineEntry, KindTag |
| County page | Breadcrumb, YearPicker, ShowNumbers, MeasureRow, StatusChip, ReportingScore, ChangeList |
| State page | Breadcrumb, YearPicker, FindingCard, CountyGrid, ShowNumbers, StatusChip, ReportingScore, RulesList, ChangeList, WhereNext |
| Search results | SearchBar, FilterPanel, SearchResults, ShowNumbers |
| Explore the data | FilterPanel, Tabs, ScatterPlot, DataTable, Button |
| Live wait times | Breadcrumb, LiveStatus, SearchBar, WaitRow, ActionPanel, UnknownsBox |
| How we know | StateMultiple-style grids, UnknownsBox |
| Phone screens | PhoneHeader, PhoneListRow, and the same components at one column |
