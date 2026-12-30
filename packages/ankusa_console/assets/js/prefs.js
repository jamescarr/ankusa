// What the operator chose for the theme and the rail, kept in localStorage and
// shown on <html>:
//
//   * data-theme: the daisyUI theme in force, `ankusa-light` or `ankusa-dark`
//     (the operator's choice, or the system's when they chose System);
//   * data-theme-choice: `system`, `light` or `dark`;
//   * data-rail: `collapsed` or `expanded`;
//   * data-keys: `on` or `off`, whether the single-letter keys (g, /, j, k, ?)
//     do anything (DESIGN.md, "Keys");
//   * data-platform: `mac` or `other`, which names the palette's chord ⌘ K or
//     Ctrl K.
//
// theme.js applies them before the page paints; app.js changes them. Each
// change fires `ankusa:prefs` on window.

const THEME_KEY = "ankusa:theme"
const RAIL_KEY = "ankusa:rail"
const KEYS_KEY = "ankusa:keys"
const THEMES = {light: "ankusa-light", dark: "ankusa-dark"}
const darkScheme = window.matchMedia("(prefers-color-scheme: dark)")
const navigator = window.navigator || {}
const platform = /mac|iphone|ipad/i.test(
  (navigator.userAgentData && navigator.userAgentData.platform) || navigator.platform || "",
)
  ? "mac"
  : "other"

// A browser that refuses storage (a private window, a policy) still gets the
// choice for this page: it is kept on <html>, which is where it is read.
const read = key => {
  try {
    return window.localStorage.getItem(key)
  } catch (_error) {
    return null
  }
}

const write = (key, value) => {
  try {
    if (value === null) window.localStorage.removeItem(key)
    else window.localStorage.setItem(key, value)
  } catch (_error) {
    // Kept on <html> only.
  }
}

const validTheme = value => (value === "light" || value === "dark" ? value : "system")

/** The theme the operator chose: `system`, `light` or `dark`. */
export const themeChoice = () =>
  document.documentElement.dataset.themeChoice || validTheme(read(THEME_KEY))

/** Whether the operator collapsed the rail. */
export const railCollapsed = () =>
  (document.documentElement.dataset.rail || read(RAIL_KEY)) === "collapsed"

/** Whether the single-letter keys are on (they are unless the operator turned them off). */
export const singleKeys = () => (document.documentElement.dataset.keys || read(KEYS_KEY)) !== "off"

// The choices this page holds, for a change of one of them that keeps the others.
const current = () => {
  const root = document.documentElement
  return {theme: themeChoice(), rail: root.dataset.rail, keys: root.dataset.keys}
}

/** Puts the stored choices (or the ones given) on <html>. */
export function apply({
  theme = validTheme(read(THEME_KEY)),
  rail = read(RAIL_KEY),
  keys = read(KEYS_KEY),
} = {}) {
  const root = document.documentElement
  const resolved = theme === "system" ? (darkScheme.matches ? "dark" : "light") : theme

  root.dataset.theme = THEMES[resolved]
  root.dataset.themeChoice = theme
  root.dataset.rail = rail === "collapsed" ? "collapsed" : "expanded"
  root.dataset.keys = keys === "off" ? "off" : "on"
  root.dataset.platform = platform
  window.dispatchEvent(
    new CustomEvent("ankusa:prefs", {
      detail: {theme, rail: root.dataset.rail, keys: root.dataset.keys},
    }),
  )
}

/** Chooses `system`, `light` or `dark`, for this tab and the next. */
export function setTheme(choice) {
  const theme = validTheme(choice)
  write(THEME_KEY, theme === "system" ? null : theme)
  apply({...current(), theme})
}

/** Collapses the rail to icons, or expands it, for this tab and the next. */
export function setRailCollapsed(collapsed) {
  write(RAIL_KEY, collapsed ? "collapsed" : null)
  apply({...current(), rail: collapsed ? "collapsed" : "expanded"})
}

/** Turns the single-letter keys on or off, for this tab and the next. */
export function setSingleKeys(on) {
  write(KEYS_KEY, on ? null : "off")
  apply({...current(), keys: on ? "on" : "off"})
}

/** Follows the system's scheme under System, and a choice made in another tab. */
export function watch() {
  darkScheme.addEventListener("change", () => apply(current()))

  window.addEventListener("storage", event => {
    if ([THEME_KEY, RAIL_KEY, KEYS_KEY, null].includes(event.key)) apply()
  })
}
