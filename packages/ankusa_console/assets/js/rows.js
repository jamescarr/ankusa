// What a click inside a `data_table` belongs to, as a decision over the DOM's
// plain fields (`tagName`, `hasAttribute`, `disabled`, `parentElement`). The
// `.DataTable` hook of `UI.data_table/1` reads the page and acts;
// test/js/rows_test.mjs tests this alone.
//
// LiveView gives a click to the nearest element with `phx-click`. In a row
// that opens, that is the row for every link, button or field of a cell that
// has no `phx-click` of its own, and Enter on a button, or Space on a
// checkbox, is a click too: the control would do its own thing and open the
// row as well.

const CONTROLS = new Set(["button", "input", "select", "textarea", "label", "summary"])

const isControl = el => {
  const tag = el.tagName.toLowerCase()
  return CONTROLS.has(tag) || (tag === "a" && el.hasAttribute("href"))
}

/**
 * Whether a click on `target` would reach a row's `phx-click` through a
 * control that is not the row's: walking up from `target` to `table` (not
 * included), the first element with an enabled `phx-click` is a `tr`, and a
 * control was passed on the way.
 */
export function strays(target, table) {
  let control = false
  for (let el = target; el && el !== table; el = el.parentElement) {
    if (el.hasAttribute("phx-click") && !el.disabled) return control && el.tagName.toLowerCase() === "tr"
    if (isControl(el)) control = true
  }
  return false
}
