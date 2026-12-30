// What a click inside a `data_table` belongs to (assets/js/rows.js), on the
// real file.
//
//   node --no-warnings test/js/rows_test.mjs
//
// `AnkusaConsoleWeb.UITest` runs it inside `mix test`.

import assert from "node:assert/strict"
import {test} from "node:test"
import {strays} from "../../assets/js/rows.js"

// An element as far as strays/2 reads it, under `parent`.
const el = (tagName, attrs = {}, parent = null, disabled = false) => ({
  tagName: tagName.toUpperCase(),
  parentElement: parent,
  disabled,
  hasAttribute: name => Object.hasOwn(attrs, name),
})

// A table wrapper, its row (opening when `opens`), and one cell of it.
const table = (opens = true) => {
  const wrap = el("div")
  const tbody = el("tbody", {}, el("table", {}, wrap))
  const row = el("tr", opens ? {"phx-click": "[]"} : {}, tbody)
  return {wrap, row, cell: el("td", {}, row)}
}

test("a control without a click of its own in a row that opens strays to the row", () => {
  const {wrap, cell} = table()
  const button = el("button", {}, cell)

  assert.equal(strays(button, wrap), true, "a button")
  assert.equal(strays(el("span", {}, button), wrap), true, "an icon inside a button")
  assert.equal(strays(el("input", {type: "checkbox"}, cell), wrap), true, "a checkbox")
  assert.equal(strays(el("label", {}, cell), wrap), true, "a label")
  assert.equal(strays(el("a", {href: "/x"}, cell), wrap), true, "a link")
  assert.equal(strays(el("button", {}, el("form", {}, cell)), wrap), true, "a button of a form")

  const off = el("button", {"phx-click": "[]"}, cell, true)
  assert.equal(strays(el("span", {}, off), wrap), true, "a disabled button's click is not its own")
})

test("the row itself, a cell's text and a control with its own click are the row's or the control's", () => {
  const {wrap, row, cell} = table()

  assert.equal(strays(row, wrap), false, "the row")
  assert.equal(strays(cell, wrap), false, "a cell")
  assert.equal(strays(el("span", {}, cell), wrap), false, "text in a cell")
  assert.equal(strays(el("a", {}, cell), wrap), false, "an anchor without href")

  const own = el("button", {"phx-click": "[]"}, cell)
  assert.equal(strays(own, wrap), false, "a button with its own phx-click")
  assert.equal(strays(el("span", {}, own), wrap), false, "an icon inside it")
})

test("only a row's click is guarded", () => {
  const {wrap, cell} = table(false)
  assert.equal(strays(el("button", {}, cell), wrap), false, "a row that does not open")

  const box = el("div", {"phx-click": "[]"}, cell)
  assert.equal(strays(el("button", {}, box), wrap), false, "a click owner that is not a row")

  const outside = el("tr", {"phx-click": "[]"}, null)
  const inner = el("div", {}, el("td", {}, outside))
  assert.equal(strays(el("button", {}, inner), inner), false, "the walk stops at the table")
})
