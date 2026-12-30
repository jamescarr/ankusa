defmodule AnkusaConsoleWeb.SessionHTML do
  @moduledoc """
  The sign-in page: one password field for an Ankusa admin token, and the
  sentence that says why the last one was refused.
  """
  use AnkusaConsoleWeb, :html

  attr :flash, :map, required: true
  attr :form, Phoenix.HTML.Form, required: true
  attr :error, :string, default: nil

  def new(assigns) do
    ~H"""
    <Layouts.plain flash={@flash}>
      <div class="space-y-6 rounded-box border border-base-300 bg-base-100 p-6">
        <div class="space-y-1">
          <h1 class="text-xl font-semibold">Sign in</h1>
          <p class="text-sm text-base-content/70">
            Paste an Ankusa admin token that holds tenant:*. The console sends every
            request it makes for you under it, so the nodes enforce its scopes and
            their audit trails name it.
          </p>
        </div>

        <div :if={@error} id="sign-in-error" role="alert" class="alert alert-error">
          <.icon name="hero-exclamation-circle" class="size-5" />
          <span>{@error}</span>
        </div>

        <.form for={@form} id="sign-in" action={~p"/sign-in"} method="post">
          <.input
            field={@form[:token]}
            type="password"
            label="Admin token"
            autocomplete="off"
            spellcheck="false"
            required
          />
          <.button variant="primary" class="btn btn-primary w-full">Sign in</.button>
        </.form>
      </div>
    </Layouts.plain>
    """
  end
end
