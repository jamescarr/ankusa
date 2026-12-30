// The shell's browser side: the theme, the rail and the single-letter keys the
// operator chooses (assets/js/prefs.js), applied before the page paints
// (theme.js) and changed by the `Theme`, `Rail` and `SingleKeys` hooks
// (app.js).
//
// It runs the real files, unchanged, in one fresh `vm` realm per page load,
// with a small browser of its own: one localStorage shared by every tab, the
// system's colour scheme, and the toggle, the rail button and the keys switch
// as `Layouts.theme_toggle/1`, `Layouts.app/1` and `Layouts.shortcuts/1`
// render them. app.js's imports from Phoenix, the colocated hooks and topbar
// are stubs; prefs.js is the real
// file, loaded once for theme.js and once for app.js, because esbuild builds
// them as two bundles.
//
//   node --experimental-vm-modules --no-warnings test/js/shell_test.mjs
//
// `AnkusaConsoleWeb.ShellJsTest` runs it inside `mix test`.

import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import path from "node:path"
import {test} from "node:test"
import {fileURLToPath} from "node:url"
import vm from "node:vm"

const ASSETS = fileURLToPath(new URL("../../assets/js/", import.meta.url))

// --- events -----------------------------------------------------------------

class Target {
  constructor() {
    this.listeners = new Map()
  }

  addEventListener(type, listener) {
    if (!this.listeners.has(type)) this.listeners.set(type, new Set())
    this.listeners.get(type).add(listener)
  }

  removeEventListener(type, listener) {
    this.listeners.get(type)?.delete(listener)
  }

  dispatchEvent(event) {
    for (const listener of [...(this.listeners.get(event.type) ?? [])]) listener(event)
    return true
  }
}

class CustomEvent {
  constructor(type, {detail = null} = {}) {
    this.type = type
    this.detail = detail
  }
}

// --- the DOM, as far as the hooks read it -----------------------------------

const camel = name => name.replace(/-([a-z])/g, (_match, letter) => letter.toUpperCase())

// The only selectors the shell's scripts use are `[data-…]`; anything else
// is a change this browser does not model, so it fails loudly.
const dataSelector = selector => {
  const match = /^\[data-([a-z-]+)\]$/.exec(selector)
  if (!match) throw new Error(`this test's DOM supports only [data-…] selectors, got ${selector}`)
  return camel(match[1])
}

class Element extends Target {
  constructor(tag, attributes = {}, children = []) {
    super()
    this.tag = tag
    this.parent = null
    this.children = []
    this.attributes = new Map()
    this.dataset = {}
    for (const [name, value] of Object.entries(attributes)) this.setAttribute(name, value)
    for (const child of children) this.append(child)
  }

  append(child) {
    child.parent = this
    this.children.push(child)
    return child
  }

  setAttribute(name, value) {
    if (name.startsWith("data-")) this.dataset[camel(name.slice(5))] = String(value)
    else this.attributes.set(name, String(value))
  }

  getAttribute(name) {
    if (name.startsWith("data-")) return this.dataset[camel(name.slice(5))] ?? null
    return this.attributes.get(name) ?? null
  }

  contains(other) {
    for (let node = other; node; node = node.parent) if (node === this) return true
    return false
  }

  closest(selector) {
    const key = dataSelector(selector)
    for (let node = this; node; node = node.parent) if (key in node.dataset) return node
    return null
  }

  querySelectorAll(selector) {
    const key = dataSelector(selector)
    const found = []
    const walk = node => {
      for (const child of node.children) {
        if (key in child.dataset) found.push(child)
        walk(child)
      }
    }
    walk(this)
    return found
  }

  // A click on this element, bubbling up to the root.
  click() {
    const event = {type: "click", target: this}
    for (let node = this; node; node = node.parent) node.dispatchEvent(event)
  }
}

// --- the browser ------------------------------------------------------------

class Browser {
  constructor({dark = false, storageRefused = false, platform = null} = {}) {
    this.dark = dark
    this.storageRefused = storageRefused
    this.platform = platform
    this.storage = new Map()
    this.tabs = []
  }

  async open() {
    const tab = new Tab(this)
    this.tabs.push(tab)
    await tab.load()
    return tab
  }

  // The operator's system switches between light and dark.
  setDark(dark) {
    this.dark = dark
    for (const tab of this.tabs) for (const list of tab.mediaLists) list.dispatchEvent({type: "change"})
  }

  // What a write in one tab announces to the others.
  stored(from, key) {
    for (const tab of this.tabs) {
      if (tab !== from) tab.window.dispatchEvent({type: "storage", key})
    }
  }
}

class Tab {
  constructor(browser) {
    this.browser = browser
  }

  // A page load: theme.js runs in the head, then the body is there, then
  // app.js runs and LiveView mounts the hooks.
  async load() {
    const browser = this.browser
    const tab = this
    const window = new Target()
    const html = new Element("html", {lang: "en"})
    this.html = html
    this.window = window
    this.mediaLists = []
    this.mounted = []

    const localStorage = {
      getItem: key => browser.storage.get(key) ?? null,
      setItem: (key, value) => {
        browser.storage.set(key, String(value))
        browser.stored(tab, key)
      },
      removeItem: key => {
        browser.storage.delete(key)
        browser.stored(tab, key)
      },
    }

    const csrf = {getAttribute: name => (name === "content" ? "csrf" : null)}
    const document = {
      documentElement: html,
      querySelector: selector => {
        if (selector === "meta[name='csrf-token']") return csrf
        throw new Error(`this test's document has no ${selector}`)
      },
    }

    const matchMedia = query => {
      assert.equal(query, "(prefers-color-scheme: dark)")
      const list = new Target()
      Object.defineProperty(list, "matches", {get: () => browser.dark})
      this.mediaLists.push(list)
      return list
    }

    const globals = {
      document,
      matchMedia,
      CustomEvent,
      console,
      process: {env: {NODE_ENV: "test"}},
      addEventListener: window.addEventListener.bind(window),
      removeEventListener: window.removeEventListener.bind(window),
      dispatchEvent: window.dispatchEvent.bind(window),
    }
    if (browser.platform) globals.navigator = {platform: browser.platform}
    const realm = vm.createContext(globals)
    realm.window = realm
    Object.defineProperty(realm, "localStorage", {
      get() {
        if (browser.storageRefused) throw new Error("SecurityError: storage is disabled")
        return localStorage
      },
    })
    this.realm = realm

    await run("theme.js", realm, {})
    // What the first paint sees: theme.js is not deferred.
    this.painted = {...html.dataset}

    this.toggle = html.append(
      new Element(
        "div",
        {id: "theme-toggle", role: "group"},
        ["system", "light", "dark"].map(
          value => new Element("button", {"data-set-theme": value, "aria-pressed": "false"}),
        ),
      ),
    )
    this.railButton = html.append(
      new Element("button", {id: "rail-toggle", "aria-controls": "rail", "aria-expanded": "true"}),
    )
    this.keysSwitch = html.append(new Element("input", {id: "single-keys", type: "checkbox"}))
    this.keysSwitch.checked = true

    const app = {LiveSocket: null}
    await run("app.js", realm, app)
    const hooks = app.LiveSocket.options.hooks
    assert.equal(realm.liveSocket, app.LiveSocket, "app.js exposes its LiveSocket on window")
    assert.ok(app.LiveSocket.connected, "app.js connects its LiveSocket")
    this.mount(hooks.Theme, this.toggle)
    this.mount(hooks.Rail, this.railButton)
    this.mount(hooks.SingleKeys, this.keysSwitch)
    return this
  }

  // The operator flips the keys switch.
  setKeys(on) {
    this.keysSwitch.checked = on
    this.keysSwitch.dispatchEvent({type: "change", target: this.keysSwitch})
  }

  mount(hook, el) {
    assert.ok(hook, "app.js registers the hook")
    const instance = {...hook, el}
    instance.mounted()
    this.mounted.push(instance)
  }

  // A reload: LiveView destroys the hooks, then the page loads again.
  async reload() {
    for (const instance of this.mounted) instance.destroyed?.()
    return this.load()
  }

  attr(name) {
    return this.html.getAttribute(name)
  }

  button(choice) {
    return this.toggle.querySelectorAll("[data-set-theme]").find(b => b.dataset.setTheme === choice)
  }

  pressed() {
    return this.toggle
      .querySelectorAll("[data-set-theme]")
      .filter(b => b.getAttribute("aria-pressed") === "true")
      .map(b => b.dataset.setTheme)
  }
}

// --- loading the scripts ----------------------------------------------------

// The stubbed modules of app.js; the `app` object records the LiveSocket.
function stub(specifier, realm, app) {
  const make = (names, fill) =>
    new vm.SyntheticModule(names, function () { fill(this) }, {context: realm, identifier: specifier})

  switch (specifier) {
    case "phoenix_html":
      return make([], () => {})
    case "phoenix":
      return make(["Socket"], m => m.setExport("Socket", class Socket {}))
    case "phoenix_live_view":
      return make(["LiveSocket"], m =>
        m.setExport(
          "LiveSocket",
          class LiveSocket {
            constructor(url, socket, options) {
              this.options = options
              this.connected = false
              app.LiveSocket = this
            }

            connect() {
              this.connected = true
            }
          },
        ),
      )
    case "phoenix-colocated/ankusa_console":
      return make(["hooks"], m => m.setExport("hooks", {}))
    case "../vendor/topbar":
      return make(["default"], m => m.setExport("default", {config() {}, show() {}, hide() {}}))
    default:
      return null
  }
}

// Runs one entry point (one esbuild bundle) in the page's realm: its own
// module map, so prefs.js is evaluated once per bundle, as in the browser.
async function run(entry, realm, app) {
  const modules = new Map()
  const load = file => {
    if (!modules.has(file)) {
      modules.set(
        file,
        new vm.SourceTextModule(readFileSync(file, "utf8"), {context: realm, identifier: file}),
      )
    }
    return modules.get(file)
  }

  const root = load(path.join(ASSETS, entry))
  await root.link((specifier, referrer) => {
    const stubbed = stub(specifier, realm, app)
    if (stubbed) return stubbed
    if (!specifier.startsWith(".")) throw new Error(`${entry}: no stub for ${specifier}`)
    const file = path.resolve(path.dirname(referrer.identifier), specifier)
    return load(path.extname(file) ? file : `${file}.js`)
  })
  await root.evaluate()
}

// --- the tests --------------------------------------------------------------

test("a chosen theme is on <html>, marks its button, and is applied before the paint after a reload", async () => {
  const browser = new Browser({dark: false})
  const tab = await browser.open()

  assert.equal(tab.attr("data-theme"), "ankusa-light")
  assert.equal(tab.attr("data-theme-choice"), "system")
  assert.deepEqual(tab.pressed(), ["system"])

  tab.button("dark").click()
  assert.equal(tab.attr("data-theme"), "ankusa-dark")
  assert.equal(tab.attr("data-theme-choice"), "dark")
  assert.deepEqual(tab.pressed(), ["dark"])

  await tab.reload()
  assert.equal(tab.painted.theme, "ankusa-dark", "theme.js applies the choice before app.js runs")
  assert.equal(tab.painted.themeChoice, "dark")
  assert.equal(tab.attr("data-theme"), "ankusa-dark")
  assert.deepEqual(tab.pressed(), ["dark"])

  tab.button("light").click()
  await tab.reload()
  assert.equal(tab.painted.theme, "ankusa-light")
  assert.equal(tab.attr("data-theme-choice"), "light")
  assert.deepEqual(tab.pressed(), ["light"])
})

test("System follows prefers-color-scheme, live and after a reload; Light and Dark do not", async () => {
  const browser = new Browser({dark: true})
  const tab = await browser.open()

  assert.equal(tab.painted.theme, "ankusa-dark")
  assert.equal(tab.attr("data-theme-choice"), "system")

  browser.setDark(false)
  assert.equal(tab.attr("data-theme"), "ankusa-light")
  browser.setDark(true)
  assert.equal(tab.attr("data-theme"), "ankusa-dark")

  tab.button("light").click()
  browser.setDark(false)
  browser.setDark(true)
  assert.equal(tab.attr("data-theme"), "ankusa-light", "an explicit Light ignores the system")
  await tab.reload()
  assert.equal(tab.painted.theme, "ankusa-light")

  tab.button("dark").click()
  browser.setDark(false)
  assert.equal(tab.attr("data-theme"), "ankusa-dark", "an explicit Dark ignores the system")

  tab.button("system").click()
  assert.equal(tab.attr("data-theme"), "ankusa-light")
  assert.equal(tab.attr("data-theme-choice"), "system")
  assert.deepEqual(tab.pressed(), ["system"])

  browser.setDark(true)
  await tab.reload()
  assert.equal(tab.painted.theme, "ankusa-dark", "System after a reload reads the system's scheme")
  assert.equal(tab.painted.themeChoice, "system")
  browser.setDark(false)
  assert.equal(tab.attr("data-theme"), "ankusa-light")
})

test("the collapsed rail survives a reload, expands again, and leaves the theme alone", async () => {
  const browser = new Browser()
  const tab = await browser.open()

  assert.equal(tab.attr("data-rail"), "expanded")
  assert.equal(tab.railButton.getAttribute("aria-expanded"), "true")

  tab.button("dark").click()
  tab.railButton.click()
  assert.equal(tab.attr("data-rail"), "collapsed")
  assert.equal(tab.railButton.getAttribute("aria-expanded"), "false")
  assert.equal(tab.attr("data-theme"), "ankusa-dark")

  await tab.reload()
  assert.equal(tab.painted.rail, "collapsed", "theme.js collapses the rail before the paint")
  assert.equal(tab.railButton.getAttribute("aria-expanded"), "false")
  assert.equal(tab.attr("data-theme"), "ankusa-dark")

  tab.railButton.click()
  assert.equal(tab.attr("data-rail"), "expanded")
  assert.equal(tab.railButton.getAttribute("aria-expanded"), "true")
  await tab.reload()
  assert.equal(tab.painted.rail, "expanded")
  assert.equal(tab.attr("data-theme"), "ankusa-dark")
})

test("a choice made in one tab reaches the others", async () => {
  const browser = new Browser()
  const first = await browser.open()
  const second = await browser.open()

  first.button("dark").click()
  assert.equal(second.attr("data-theme"), "ankusa-dark")
  assert.equal(second.attr("data-theme-choice"), "dark")
  assert.deepEqual(second.pressed(), ["dark"])

  first.railButton.click()
  assert.equal(second.attr("data-rail"), "collapsed")
  assert.equal(second.railButton.getAttribute("aria-expanded"), "false")

  first.button("system").click()
  assert.equal(second.attr("data-theme-choice"), "system")
  assert.equal(second.attr("data-theme"), "ankusa-light")
})

test("the single-letter keys, turned off, stay off across a reload and in every tab", async () => {
  const browser = new Browser()
  const first = await browser.open()
  const second = await browser.open()

  assert.equal(first.attr("data-keys"), "on")
  assert.equal(first.keysSwitch.checked, true)

  first.button("dark").click()
  first.railButton.click()
  first.setKeys(false)
  assert.equal(first.attr("data-keys"), "off")
  assert.equal(first.attr("data-theme"), "ankusa-dark", "the switch leaves the theme alone")
  assert.equal(first.attr("data-rail"), "collapsed", "and the rail")
  assert.equal(second.attr("data-keys"), "off")
  assert.equal(second.keysSwitch.checked, false)

  first.button("light").click()
  first.railButton.click()
  assert.equal(first.attr("data-keys"), "off", "a theme or rail change keeps the keys off")

  await first.reload()
  assert.equal(first.painted.keys, "off", "theme.js turns them off before the paint")
  assert.equal(first.keysSwitch.checked, false)

  second.setKeys(true)
  assert.equal(first.attr("data-keys"), "on")
  assert.equal(first.keysSwitch.checked, true)
  await first.reload()
  assert.equal(first.painted.keys, "on")
})

test("the platform names the palette's chord", async () => {
  assert.equal((await new Browser({platform: "MacIntel"}).open()).painted.platform, "mac")
  assert.equal((await new Browser({platform: "Win32"}).open()).painted.platform, "other")
  assert.equal((await new Browser().open()).painted.platform, "other")
})

test("a browser that refuses storage keeps the choice for the page", async () => {
  const browser = new Browser({storageRefused: true})
  const tab = await browser.open()

  assert.equal(tab.attr("data-theme-choice"), "system")
  tab.button("dark").click()
  assert.equal(tab.attr("data-theme"), "ankusa-dark")
  assert.deepEqual(tab.pressed(), ["dark"])
  tab.railButton.click()
  assert.equal(tab.attr("data-rail"), "collapsed")
  assert.equal(tab.railButton.getAttribute("aria-expanded"), "false")
  assert.equal(tab.attr("data-theme"), "ankusa-dark", "collapsing keeps the page's theme")
  tab.setKeys(false)
  assert.equal(tab.attr("data-keys"), "off")
  tab.button("light").click()
  assert.equal(tab.attr("data-keys"), "off", "a theme change keeps the page's keys")
  assert.equal(tab.keysSwitch.checked, false)

  await tab.reload()
  assert.equal(tab.attr("data-theme-choice"), "system")
  assert.equal(tab.attr("data-rail"), "expanded")
  assert.equal(tab.attr("data-keys"), "on")
})
