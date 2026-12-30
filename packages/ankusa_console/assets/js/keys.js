// The console's keys (DESIGN.md, "Keys"), as decisions over plain values: what
// a key press does, which palette entries a query shows, where a move in a list
// lands. No DOM here: the `.CommandPalette` hook of `Layouts.command_palette/1`
// reads the page and acts, and test/js/keys_test.mjs tests these alone.

/** How long after `g` its second letter still counts, in milliseconds. */
export const CHORD_MS = 1500

// Inputs where neither letters nor the arrows mean anything to the control
// (a radio group and a range take the arrows).
const TYPED = new Set(["button", "submit", "reset", "checkbox", "color", "file"])

/** Whether keys typed in `el` are the control's, where the page's keys must do nothing. */
export function isField(el) {
  if (!el || !el.tagName) return false
  if (el.isContentEditable) return true
  const tag = el.tagName.toLowerCase()
  if (tag === "textarea" || tag === "select") return true
  if (tag !== "input") return false
  return !TYPED.has((el.getAttribute("type") || "text").toLowerCase())
}

/**
 * What a key press does, or `null` for nothing.
 *
 * `field`: the press is in a text field. `dialog`: the open dialog, `null`,
 * `"palette"`, `"sheet"` (the list of keys) or `"other"` (a confirmation).
 * `singleKeys`: the operator left the single-letter keys on. `pending`: a `g`
 * was pressed less than `CHORD_MS` ago. `keys`: the destinations' letters.
 *
 * The actions: `{type: "palette"}` (open or close it), `{type: "pending"}` (a
 * `g`, waiting for its letter), `{type: "go", key}`, `{type: "filter"}`,
 * `{type: "move", by}` and `{type: "sheet"}`.
 */
export function interpret(event, {field, dialog, singleKeys, pending, keys}) {
  if (event.isComposing) return null
  const key = event.key || ""

  if (key.toLowerCase() === "k" && (event.metaKey || event.ctrlKey) && !event.altKey && !event.shiftKey) {
    return dialog === "other" ? null : {type: "palette"}
  }

  if (event.metaKey || event.ctrlKey || event.altKey) return null
  if (field || dialog) return null
  if (key === "ArrowDown") return {type: "move", by: 1}
  if (key === "ArrowUp") return {type: "move", by: -1}
  if (!singleKeys || key.length !== 1) return null

  const letter = key.toLowerCase()
  if (pending && keys.includes(letter)) return {type: "go", key: letter}
  if (letter === "j") return {type: "move", by: 1}
  if (letter === "k") return {type: "move", by: -1}
  if (event.repeat) return null
  if (letter === "g") return {type: "pending"}
  if (key === "/") return {type: "filter"}
  if (key === "?") return {type: "sheet"}
  return null
}

const IDS = {
  tenant: /^[A-Za-z0-9_-]{1,64}$/,
  route: /^[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?$/,
}

/** Whether `value` is a tenant id (`param` `"tenant"`) or a route id (`"route"`). */
export const validId = (param, value) => IDS[param].test(value)

/**
 * The palette entries a query shows, in the order given.
 *
 * `entries` are `{id, text, param}`: `text` is the lowercase label, `param` is
 * `null`, `"tenant"` or `"route"` for "Go to tenant…" and "Go to route…".
 * `mode` is `null`, or the `param` the operator chose an entry of, whose id is
 * the query. Each shown entry is `{id, value}`, where `value` is the id a
 * param entry opens (the trimmed query, when it is a valid id) or `null`.
 */
export function visible(entries, query, mode) {
  const trimmed = query.trim()
  const words = trimmed.toLowerCase().split(/\s+/).filter(Boolean)
  const matches = text => words.every(word => text.includes(word))
  const shown = []

  for (const {id, text, param} of entries) {
    if (mode) {
      if (param === mode) shown.push({id, value: validId(param, trimmed) ? trimmed : null})
    } else if (param) {
      const value = validId(param, trimmed) ? trimmed : null
      if (words.length === 0 || value || matches(text)) shown.push({id, value})
    } else if (matches(text)) {
      shown.push({id, value: null})
    }
  }

  return shown
}

/** The row a move of `by` lands on, from row `at` (`-1` for none) of `count`. */
export function step(at, by, count) {
  if (count === 0) return -1
  if (at < 0) return by > 0 ? 0 : count - 1
  return Math.min(count - 1, Math.max(0, at + by))
}
