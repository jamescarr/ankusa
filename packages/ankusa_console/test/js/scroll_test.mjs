// A scrolled container's offset after its content shrank (assets/js/scroll.js),
// on the real file.
//
//   node --no-warnings test/js/scroll_test.mjs
//
// `AnkusaConsoleWeb.ShellJsTest` runs it inside `mix test`.

import assert from "node:assert/strict"
import {test} from "node:test"
import {clamp} from "../../assets/js/scroll.js"

// A container as WebKit leaves it: `scrollTop` is whatever was last set, and
// nothing clamps it when the content changes.
const box = (scrollTop, scrollHeight, clientHeight) => ({scrollTop, scrollHeight, clientHeight})

test("a container scrolled past the end of its shorter content is put back at the end", () => {
  // The limit editor scrolled 255 px to its Review button; the review that
  // replaced the form fits the container.
  const fits = box(255, 837, 837)
  assert.equal(clamp(fits), true)
  assert.equal(fits.scrollTop, 0)

  const longer = box(900, 1200, 837)
  assert.equal(clamp(longer), true)
  assert.equal(longer.scrollTop, 363)
})

test("a container within its content keeps its offset", () => {
  for (const [scrollTop, scrollHeight, clientHeight] of [
    [0, 837, 837],
    [255, 1092, 837],
    [255, 1200, 837],
    [0, 400, 837],
  ]) {
    const el = box(scrollTop, scrollHeight, clientHeight)
    assert.equal(clamp(el), false, `${scrollTop} of ${scrollHeight} in ${clientHeight}`)
    assert.equal(el.scrollTop, scrollTop)
  }
})
