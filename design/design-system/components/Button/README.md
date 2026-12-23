# Button

Buttons do one thing and say it with a verb in sentence case: "Find your county's ballot tracker", "Download brief", "Open in Explore".

| Variant | Use when |
|---|---|
| `dd-btn--primary` (ink fill) | The one action the page is for. At most one per view. |
| `dd-btn` (outline) | Every other action. |
| `dd-btn--on-night` | The action inside a night panel, such as "What can I do?". |

States: hover darkens nothing (the border already carries it); focus shows `--focus-ring`; disabled drops the border to `--line` and text to `--ink-muted`. Minimum height is `--touch-min` (44px). Links that go somewhere are `<a class="dd-btn">`; actions are `<button type="button">`.

Don't: write "Click here", "Learn more" or "Submit"; use orange or blue fills for buttons (those colours carry meaning in the data).
