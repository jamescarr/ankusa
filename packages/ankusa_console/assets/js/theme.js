// Loaded in <head>, not deferred: the theme and the rail the operator chose
// are on <html> before the page paints. A file of its own because the
// console's content security policy allows no inline script.
import {apply, watch} from "./prefs"

apply()
watch()
