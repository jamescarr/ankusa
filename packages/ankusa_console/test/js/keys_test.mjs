// The console's keys (assets/js/keys.js): what a key press does, which palette
// entries a query shows, and where a move in a list lands, on the real file.
//
//   node --no-warnings test/js/keys_test.mjs
//
// `AnkusaConsoleWeb.KeysTest` runs it inside `mix test`.

import assert from "node:assert/strict"
import {test} from "node:test"
import {CHORD_MS, interpret, isField, step, visible} from "../../assets/js/keys.js"

// DESIGN.md, "Keys": the destinations' letters, in the rail's order.
const KEYS = ["o", "t", "r", "s", "d", "p", "q", "a"]

const press = (key, mods = {}) => ({key, metaKey: false, ctrlKey: false, altKey: false, shiftKey: false, ...mods})
const at = (overrides = {}) => ({field: false, dialog: null, singleKeys: true, pending: false, keys: KEYS, ...overrides})

test("g then a destination's letter goes there; any other letter does not", () => {
  assert.deepEqual(interpret(press("g"), at()), {type: "pending"})

  for (const key of KEYS) {
    assert.deepEqual(interpret(press(key), at({pending: true})), {type: "go", key})
    assert.deepEqual(interpret(press(key.toUpperCase(), {shiftKey: true}), at({pending: true})), {
      type: "go",
      key,
    })
  }

  assert.equal(interpret(press("x"), at({pending: true})), null)
  assert.equal(interpret(press("o"), at()), null, "a letter alone is not a chord")
  assert.deepEqual(interpret(press("g"), at({pending: true})), {type: "pending"}, "g g starts again")
  assert.ok(CHORD_MS >= 1000)
})

test("/, j, k, the arrows and ? do what DESIGN.md says", () => {
  assert.deepEqual(interpret(press("/"), at()), {type: "filter"})
  assert.deepEqual(interpret(press("j"), at()), {type: "move", by: 1})
  assert.deepEqual(interpret(press("k"), at()), {type: "move", by: -1})
  assert.deepEqual(interpret(press("ArrowDown"), at()), {type: "move", by: 1})
  assert.deepEqual(interpret(press("ArrowUp"), at()), {type: "move", by: -1})
  assert.deepEqual(interpret(press("?", {shiftKey: true}), at()), {type: "sheet"})
  assert.deepEqual(interpret(press("j", {repeat: true}), at()), {type: "move", by: 1}, "held j keeps moving")
  assert.equal(interpret(press("g", {repeat: true}), at()), null)
  assert.equal(interpret(press("Enter"), at()), null, "Enter is the row's own")
  assert.equal(interpret(press("Escape"), at()), null, "Esc is the panel's and the dialog's own")
})

test("Cmd/Ctrl+K opens the palette from anywhere but another dialog", () => {
  for (const mods of [{metaKey: true}, {ctrlKey: true}]) {
    assert.deepEqual(interpret(press("k", mods), at()), {type: "palette"})
    assert.deepEqual(interpret(press("K", mods), at({field: true})), {type: "palette"})
    assert.deepEqual(interpret(press("k", mods), at({singleKeys: false})), {type: "palette"})
    assert.deepEqual(interpret(press("k", mods), at({dialog: "palette"})), {type: "palette"})
    assert.deepEqual(interpret(press("k", mods), at({dialog: "sheet"})), {type: "palette"})
    assert.equal(interpret(press("k", mods), at({dialog: "other"})), null)
    assert.equal(interpret(press("k", {...mods, shiftKey: true}), at()), null)
    assert.equal(interpret(press("k", {...mods, altKey: true}), at()), null)
  }
})

test("single letters do nothing in a field, in a dialog, with a modifier, or turned off", () => {
  for (const key of ["g", "/", "j", "k", "?", "ArrowDown"]) {
    assert.equal(interpret(press(key), at({field: true})), null, key)
    assert.equal(interpret(press(key), at({dialog: "palette"})), null, key)
    assert.equal(interpret(press(key), at({dialog: "other"})), null, key)
    // Ctrl+K is the palette (the test above).
    if (key !== "k") assert.equal(interpret(press(key, {ctrlKey: true}), at()), null, key)
    assert.equal(interpret(press(key, {altKey: true}), at()), null, key)
  }

  for (const key of ["g", "/", "j", "k", "?"]) {
    assert.equal(interpret(press(key), at({singleKeys: false})), null, key)
  }

  assert.equal(interpret(press("o"), at({singleKeys: false, pending: true})), null)
  assert.deepEqual(interpret(press("ArrowDown"), at({singleKeys: false})), {type: "move", by: 1})
  assert.equal(interpret(press("g", {isComposing: true}), at()), null)
})

test("a text field is one where typing is text", () => {
  const el = (tagName, attrs = {}, extra = {}) => ({tagName, getAttribute: name => attrs[name] ?? null, ...extra})

  assert.equal(isField(el("INPUT")), true)
  assert.equal(isField(el("INPUT", {type: "search"})), true)
  assert.equal(isField(el("INPUT", {type: "number"})), true)
  assert.equal(isField(el("TEXTAREA")), true)
  assert.equal(isField(el("SELECT")), true)
  assert.equal(isField(el("DIV", {}, {isContentEditable: true})), true)
  assert.equal(isField(el("INPUT", {type: "radio"})), true, "a radio group takes the arrows")
  assert.equal(isField(el("INPUT", {type: "range"})), true, "and so does a range")
  assert.equal(isField(el("INPUT", {type: "checkbox"})), false)
  assert.equal(isField(el("INPUT", {type: "submit"})), false)
  assert.equal(isField(el("BUTTON")), false)
  assert.equal(isField(el("TR")), false)
  assert.equal(isField(null), false)
})

// The palette's entries as `Layouts.command_palette/1` renders them: the
// entries by id last, so that a word that is also an id chooses a label first.
const ENTRIES = [
  ...["overview", "tenants", "routes", "sources", "dead letters", "replays", "quarantine", "activity"].map(
    text => ({id: text, text, param: null}),
  ),
  {id: "node-a", text: "node a", param: null},
  {id: "node-b", text: "node b", param: null},
  {id: "theme", text: "toggle theme", param: null},
  {id: "rail", text: "collapse rail expand rail", param: null},
  {id: "shortcuts", text: "keyboard shortcuts keys", param: null},
  {id: "sign-out", text: "sign out", param: null},
  {id: "tenant", text: "go to tenant…", param: "tenant"},
  {id: "route", text: "go to route…", param: "route"},
]

const ids = shown => shown.map(entry => entry.id)

test("an empty query shows every entry, in order", () => {
  assert.deepEqual(ids(visible(ENTRIES, "", null)), ids(ENTRIES))
  assert.deepEqual(ids(visible(ENTRIES, "   ", null)), ids(ENTRIES))
  assert.ok(visible(ENTRIES, "", null).every(entry => entry.value === null))
})

test("words filter by label, in any order and case", () => {
  // Two words are never an id: the labels alone decide.
  assert.deepEqual(ids(visible(ENTRIES, "letters Dead", null)), ["dead letters"])
  assert.deepEqual(ids(visible(ENTRIES, "toggle THEME", null)), ["theme"])
  assert.deepEqual(ids(visible(ENTRIES, "node a", null)), ["node-a"])
  assert.deepEqual(ids(visible(ENTRIES, "go to", null)), ["tenant", "route"])
  assert.deepEqual(ids(visible(ENTRIES, "zzz qqq", null)), [])
  // One word may also be an id, which Go to tenant (and Go to route, when it is one) offers.
  assert.deepEqual(ids(visible(ENTRIES, "node", null)), ["node-a", "node-b", "tenant", "route"])
  assert.deepEqual(ids(visible(ENTRIES, "Dead", null)), ["dead letters", "tenant"])
  assert.deepEqual(ids(visible(ENTRIES, "keyboard", null)), ["shortcuts", "tenant", "route"])
  assert.deepEqual(ids(visible(ENTRIES, "expand", null)), ["rail", "tenant", "route"])
})

test("a typed id becomes what Go to tenant and Go to route open", () => {
  const shown = visible(ENTRIES, "acme", null)
  assert.deepEqual(shown, [
    {id: "tenant", value: "acme"},
    {id: "route", value: "acme"},
  ])

  // A tenant id that is not a route id (upper case) opens a tenant only.
  assert.deepEqual(visible(ENTRIES, " Acme_1 ", null), [{id: "tenant", value: "Acme_1"}])
  // A label that is also an id: the destination, and both id entries.
  assert.deepEqual(ids(visible(ENTRIES, "routes", null)), ["routes", "tenant", "route"])
  // Not an id at all: neither.
  assert.deepEqual(visible(ENTRIES, "acme!", null), [])
})

test("after choosing Go to tenant or Go to route, the query is the id and only that entry shows", () => {
  assert.deepEqual(visible(ENTRIES, "", "tenant"), [{id: "tenant", value: null}])
  assert.deepEqual(visible(ENTRIES, "globex", "tenant"), [{id: "tenant", value: "globex"}])
  assert.deepEqual(visible(ENTRIES, "not an id", "tenant"), [{id: "tenant", value: null}])
  assert.deepEqual(visible(ENTRIES, "drift-demo", "route"), [{id: "route", value: "drift-demo"}])
  assert.deepEqual(visible(ENTRIES, "Drift", "route"), [{id: "route", value: null}])
  assert.deepEqual(visible(ENTRIES, "overview", "route"), [{id: "route", value: "overview"}])
})

test("a move stays inside the list", () => {
  assert.equal(step(-1, 1, 3), 0)
  assert.equal(step(-1, -1, 3), 2)
  assert.equal(step(0, 1, 3), 1)
  assert.equal(step(2, 1, 3), 2)
  assert.equal(step(0, -1, 3), 0)
  assert.equal(step(-1, 1, 0), -1)
})
