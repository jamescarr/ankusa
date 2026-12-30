// Include phoenix_html to handle method=PUT/DELETE in forms and buttons.
import "phoenix_html"
// Establish Phoenix Socket and LiveView configuration.
import {Socket} from "phoenix"
import {LiveSocket} from "phoenix_live_view"
import {hooks as colocatedHooks} from "phoenix-colocated/ankusa_console"
import topbar from "../vendor/topbar"
import {
  railCollapsed,
  setRailCollapsed,
  setSingleKeys,
  setTheme,
  singleKeys,
  themeChoice,
} from "./prefs"
import {clamp} from "./scroll"

// The three-state theme toggle (`Layouts.theme_toggle/1`): a click on one of
// its `data-set-theme` buttons chooses it, and `aria-pressed` follows the
// choice, from any tab.
const Theme = {
  mounted() {
    this.sync = () => {
      const choice = themeChoice()
      for (const button of this.el.querySelectorAll("[data-set-theme]")) {
        button.setAttribute("aria-pressed", String(button.dataset.setTheme === choice))
      }
    }
    this.el.addEventListener("click", event => {
      const button = event.target.closest("[data-set-theme]")
      if (button && this.el.contains(button)) setTheme(button.dataset.setTheme)
    })
    window.addEventListener("ankusa:prefs", this.sync)
    this.sync()
  },
  destroyed() {
    window.removeEventListener("ankusa:prefs", this.sync)
  },
}

// The rail's Collapse button: icons only, or labels too, kept across reloads.
const Rail = {
  mounted() {
    this.sync = () => this.el.setAttribute("aria-expanded", String(!railCollapsed()))
    this.el.addEventListener("click", () => setRailCollapsed(!railCollapsed()))
    window.addEventListener("ankusa:prefs", this.sync)
    this.sync()
  },
  destroyed() {
    window.removeEventListener("ankusa:prefs", this.sync)
  },
}

// The switch of the single-letter keys, in the list of keys
// (`Layouts.shortcuts/1`): checked while they are on, kept across reloads.
const SingleKeys = {
  mounted() {
    this.sync = () => {
      this.el.checked = singleKeys()
    }
    this.el.addEventListener("change", () => setSingleKeys(this.el.checked))
    window.addEventListener("ankusa:prefs", this.sync)
    this.sync()
  },
  destroyed() {
    window.removeEventListener("ankusa:prefs", this.sync)
  },
}

const csrfToken = document.querySelector("meta[name='csrf-token']").getAttribute("content")
const liveSocket = new LiveSocket("/live", Socket, {
  longPollFallbackMs: 2500,
  params: {_csrf_token: csrfToken},
  hooks: {...colocatedHooks, Theme, Rail, SingleKeys},
  // The page and the panel keep a scroll offset their content still has
  // (assets/js/scroll.js: WebKit does not, and loses the next click).
  dom: {
    onPatchEnd() {
      for (const el of document.querySelectorAll("[data-clamp-scroll]")) clamp(el)
    },
  },
})

// The top progress bar, in the console's blue, only after 300 ms.
topbar.config({barColors: {0: "#1a6fd8"}, shadowColor: "rgba(0, 0, 0, .3)"})
window.addEventListener("phx:page-loading-start", _info => topbar.show(300))
window.addEventListener("phx:page-loading-stop", _info => topbar.hide())

// connect if there are any LiveViews on the page
liveSocket.connect()

// expose liveSocket on window for web console debug logs and latency simulation:
// >> liveSocket.enableDebug()
// >> liveSocket.enableLatencySim(1000)  // enabled for duration of browser session
// >> liveSocket.disableLatencySim()
window.liveSocket = liveSocket

// The lines below enable quality of life phoenix_live_reload
// development features:
//
//     1. stream server logs to the browser console
//     2. click on elements to jump to their definitions in your code editor
//
if (process.env.NODE_ENV === "development") {
  window.addEventListener("phx:live_reload:attached", ({detail: reloader}) => {
    // Enable server log streaming to client.
    // Disable with reloader.disableServerLogs()
    reloader.enableServerLogs()

    // Open configured PLUG_EDITOR at file:line of the clicked element's HEEx component
    //
    //   * click with "c" key pressed to open at caller location
    //   * click with "d" key pressed to open at function component definition location
    let keyDown
    window.addEventListener("keydown", e => keyDown = e.key)
    window.addEventListener("keyup", _e => keyDown = null)
    window.addEventListener("click", e => {
      if(keyDown === "c"){
        e.preventDefault()
        e.stopImmediatePropagation()
        reloader.openEditorAtCaller(e.target)
      } else if(keyDown === "d"){
        e.preventDefault()
        e.stopImmediatePropagation()
        reloader.openEditorAtDef(e.target)
      }
    }, true)

    window.liveReloader = reloader
  })
}
