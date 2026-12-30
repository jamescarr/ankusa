// A scrolled container whose content a LiveView patch made shorter. WebKit
// (Safari) keeps the old `scrollTop` past the new end and paints the content
// that far up until the next pointer event, which clamps it: the press on a
// button lands, the content jumps down under the pointer, and the release
// falls on another element, so the click is lost. That is the limit editor's
// Review → Apply: the form is replaced by the shorter review. Where the
// browser clamps on layout, as Chromium does, this changes nothing.
//
// app.js calls clamp/1 on every `[data-clamp-scroll]` element after each
// patch; test/js/scroll_test.mjs tests it alone.

/**
 * Puts `el.scrollTop` back inside what its content allows. Returns whether it
 * had to.
 */
export function clamp(el) {
  const max = Math.max(0, el.scrollHeight - el.clientHeight)
  if (el.scrollTop <= max) return false
  el.scrollTop = max
  return true
}
