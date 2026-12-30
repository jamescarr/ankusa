defmodule AnkusaConsoleWeb.ShellJsTest do
  # The theme and the rail live in the browser (assets/js/prefs.js, theme.js
  # and the `Theme` and `Rail` hooks of app.js), where no LiveView test reaches.
  # test/js/shell_test.mjs runs those files under Node against a small browser
  # of its own; this test makes it part of the package's suite.
  use ExUnit.Case, async: true

  @script Path.expand("../js/shell_test.mjs", __DIR__)

  test "the theme and the rail the operator chooses hold in the browser" do
    node =
      System.find_executable("node") ||
        flunk("the console's suite needs Node for #{@script}; `mise install` provides it")

    {output, status} =
      System.cmd(
        node,
        ["--experimental-vm-modules", "--no-warnings", "--test-reporter=spec", @script],
        stderr_to_stdout: true
      )

    assert status == 0, output
  end

  test "a page or panel whose content shrank keeps an offset its content has (assets/js/scroll.js)" do
    script = Path.expand("../js/scroll_test.mjs", __DIR__)

    node =
      System.find_executable("node") ||
        flunk("the console's suite needs Node for #{script}; `mise install` provides it")

    {output, status} =
      System.cmd(node, ["--no-warnings", "--test-reporter=spec", script], stderr_to_stdout: true)

    assert status == 0, output
  end
end
