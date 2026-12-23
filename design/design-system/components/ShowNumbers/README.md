# ShowNumbers

"Show the numbers" is the site's one disclosure: it opens exact rates, margins of error, sources and API paths in place, next to the plain sentence they back up. It replaced a site-wide Simple / Full detail switch, which hid a mode, sorted readers by expertise and made critics suspect two stories.

Use it on finding pages, the county page, the state page's ranked list and the search best match. Never use it to hide caveats: "What don't we know?" is always visible.

Markup: `<button type="button" class="dd-nums" aria-expanded="false" aria-controls="…"><b>#</b>Show the numbers</button>` and a `.dd-caption` beside it saying what opens ("Exact rates, margins of error, sources and the data behind this finding"). When open, the label becomes "Hide the numbers" and `aria-expanded="true"`.
