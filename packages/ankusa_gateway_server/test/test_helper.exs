ExUnit.start()

# The gateway's test helpers (`Ankusa.Gateway.TestHelpers`: unique instances
# and data dirs, free ports). A path dependency's `test/support` is not
# compiled for this project, so it is loaded here.
Code.require_file("../../ankusa_gateway/test/support/gateway_helpers.ex", __DIR__)
