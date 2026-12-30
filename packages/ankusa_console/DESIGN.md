# Ankusa console: design

## Who it is for

The person on call for an Ankusa fleet, and the support engineer asked "what is happening to tenant X". They come in bursts, often in the middle of an incident, a few times a week. They know Ankusa's words (node, tenant, source, route, sink, dead letter, quarantine, replay) and expect them unchanged.

## What kind of interface

A tool. The bar is Argo CD for status at a glance (tiles, health and sync words, a detail panel that slides over the list) and Linear for speed (dense lists, every destination on a key, a command palette). Familiar patterns, played straight. Nothing on a screen is decoration.

## The one idea that is ours

A fleet is N independent nodes. Beside every object the console shows two facts: where it lives (Shared through the fleet's store, or one copy per node) and, for a per-node object, whether the nodes agree (In sync, Drifted). Every write ends with the list of nodes and what each answered. No screen hides a node that did not answer: it says "2 of 3 nodes answered".

## Layout

- A left rail, 224 px, collapsible to 56 px of icons, the same on every page, in this order: Overview, Tenants, Routes, Sources, Dead letters, Replays, Quarantine, Activity. Pinned to its bottom: the fleet's status dot with "n of m nodes", the theme toggle, the operator (the token's fingerprint) with Sign out.
- A page header: the title, one line of context, at most one primary action, then the page's filters. The palette hint and the live indicator sit at its right, in the same place on every page.
- Lists are tables at full width. A row opens a detail panel that slides over from the right (560 px), has its own address and closes on Esc. Editing happens in the panel or on the object's own page, never in a modal. A `<dialog>` is for three things only: the command palette, the list of keys, and confirming a destructive action, which names the object and the nodes it touches.
- Under 1024 px the rail collapses to icons; under 768 px a table keeps its first two columns and the rest moves into the panel. The console is built for a laptop and must stay usable on a phone.

## Type

One family for everything: the system UI stack (`ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif`). Identifiers, paths, JSON and the numbers in tables use the system monospace stack with `font-variant-numeric: tabular-nums`. Sizes are fixed, in rem: 12, 13, 14 (body), 16, 20, 24 px. Weight 400 for text, 500 for labels and table headers, 600 for titles.

## Color

Surfaces are neutral. A color means something or it is absent.

- `base-100` is the content surface, `base-200` the rail, headers and toolbars, `base-300` borders and dividers.
- `primary`, the documentation site's blue, marks the one primary action of a page and the current selection. Never decoration, never two primary buttons in one view.
- A status is a colored dot or icon followed by a word in `base-content`. Never colored text alone: `warning` on the light surface is 2:1.
- Secondary text is `text-base-content/70`, never lighter (5.3:1 on every surface).
- A solid `error` or `warning` fill is for a count or a banner that needs attention now.

Two daisyUI themes, `ankusa-light` (the default) and `ankusa-dark` (`prefers-color-scheme: dark`), and a toggle of three states: System, Light, Dark. Every content color is at least 4.5:1 on its fill.

| Token | `ankusa-light` | `ankusa-dark` |
| --- | --- | --- |
| `--color-base-100` | `oklch(100% 0 0)` | `oklch(21% 0.014 258)` |
| `--color-base-200` | `oklch(97.5% 0.004 255)` | `oklch(17.5% 0.012 258)` |
| `--color-base-300` | `oklch(92.5% 0.008 255)` | `oklch(28% 0.018 258)` |
| `--color-base-content` | `oklch(25% 0.02 258)` | `oklch(93% 0.01 258)` |
| `--color-primary` | `oklch(55.3% 0.186 257.6)` | `oklch(72.4% 0.142 255.3)` |
| `--color-primary-content` | `oklch(100% 0 0)` | `oklch(18% 0.03 258)` |
| `--color-secondary` | `oklch(45% 0.03 258)` | `oklch(72% 0.03 258)` |
| `--color-secondary-content` | `oklch(100% 0 0)` | `oklch(18% 0.02 258)` |
| `--color-accent` | `oklch(55.3% 0.186 257.6)` | `oklch(72.4% 0.142 255.3)` |
| `--color-accent-content` | `oklch(100% 0 0)` | `oklch(18% 0.03 258)` |
| `--color-neutral` | `oklch(30% 0.02 258)` | `oklch(32% 0.02 258)` |
| `--color-neutral-content` | `oklch(97% 0.005 258)` | `oklch(93% 0.01 258)` |
| `--color-info` | `oklch(54% 0.12 240)` | `oklch(72% 0.12 240)` |
| `--color-info-content` | `oklch(100% 0 0)` | `oklch(18% 0.03 240)` |
| `--color-success` | `oklch(52% 0.125 155)` | `oklch(74% 0.15 155)` |
| `--color-success-content` | `oklch(100% 0 0)` | `oklch(18% 0.04 155)` |
| `--color-warning` | `oklch(78% 0.15 75)` | `oklch(82% 0.14 80)` |
| `--color-warning-content` | `oklch(25% 0.05 75)` | `oklch(22% 0.05 80)` |
| `--color-error` | `oklch(55% 0.2 25)` | `oklch(70% 0.17 25)` |
| `--color-error-content` | `oklch(100% 0 0)` | `oklch(18% 0.04 25)` |

Both themes: `--radius-selector: 0.25rem`, `--radius-field: 0.25rem`, `--radius-box: 0.5rem`, `--size-selector: 0.21875rem`, `--size-field: 0.21875rem`, `--border: 1px`, `--depth: 0`, `--noise: 0`.

## Status words

One word per state, the same on every page.

| Of | State | Word | Color |
| --- | --- | --- | --- |
| a node | `healthy` | Healthy | success |
| | `degraded` | Degraded | warning |
| | `not_ready` | Not ready | error |
| | `draining` | Draining | info |
| | `unreachable` | Unreachable | error, hollow dot |
| | `unauthorized` | Unauthorized | error |
| | `connecting` | Connecting | neutral |
| where an object lives | `shared` | Shared | neutral, link icon |
| | `in_sync` | In sync | success |
| | `drifted` | Drifted | warning |
| | `unknown` | Unknown | neutral |
| a write on one node | `applied` | Applied | success |
| | `unchanged` | No change | neutral |
| | `skipped` | Not applicable | neutral |
| | `failed` | Failed | error |
| a tenant | active | Active | neutral |
| | suspended | Suspended (reject), Suspended (quarantine) | error, warning |
| a quota | `ok`, `warning`, `exceeded` | Within quota, Near quota, Over quota | success, warning, error |
| a replay | `running`, `paused`, `done`, `cancelled`, `failed` | Running, Paused, Done, Cancelled, Failed | info, warning, success, neutral, error |
| a readiness check | `ok`, `failing`, `draining` | OK, Failing, Draining | success, error, info |

## Keys

| Key | Does |
| --- | --- |
| `Cmd/Ctrl+K` | the command palette |
| `g` then `o`, `t`, `r`, `s`, `d`, `p`, `q`, `a` | Overview, Tenants, Routes, Sources, Dead letters, Replays, Quarantine, Activity |
| `/` | focus the page's filter |
| `j`, `k`, the arrows | move through a list |
| `Enter` | open the row |
| `Esc` | close the panel or the dialog |
| `?` | the list of keys |

Single-letter keys do nothing while a field has focus and can be turned off from the list of keys.

## States

Every list, panel and tile has all of these, from the shared components.

- Loading: a skeleton in the shape of what is coming, shown after 200 ms. Never a spinner in the middle of a page.
- Empty: one sentence saying what would be here, and the action that puts it there.
- Error: what failed, on which node, in the node's own words when it gave any, and Retry.
- Partial: what arrived, under a banner naming the nodes that did not answer.
- Stale: an unreachable node's last snapshot stays on screen, dimmed, with its age.
- Changed: a list the operator has paged does not move under them; it says "This list changed. Reload".

## Feedback and motion

A click is acknowledged on the control within 100 ms (`phx-click-loading` and `phx-submit-loading`, styled once). The top progress bar appears after 300 ms. Hover and press take 150 ms, the panel 200 ms, and nothing else moves; `prefers-reduced-motion` removes the panel's slide. A value that changed under the operator's eyes flashes its background once, for 600 ms.

## Words

The fleet's own words, in sentence case. A button says what it does to what: "Suspend acme", "Apply on 2 nodes", "Retry on node-b". An error says what happened and what to do, with the node's label. Times are relative ("12 s ago") with the absolute UTC time in a `title`. Numbers above 9 999 are grouped; bytes use binary units (KiB, MiB).

## Never

A modal for editing. A second name for a thing. A toast as the only record of a write: the result stays on the page. A chart without a number beside it. A status that is only a color. A screen that silently leaves a node out.
