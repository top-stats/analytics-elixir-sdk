defmodule TopstatsAnalytics.MixProject do
  use Mix.Project

  def project do
    [
      app: :topstats_analytics,
      version: "0.1.0",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: [],
      description: "Official TopStats Analytics SDK for Elixir. Batching, retries, and feature flags.",
      package: [
        licenses: ["MIT"],
        links: %{"GitHub" => "https://github.com/top-stats/analytics-elixir-sdk"}
      ]
    ]
  end

  def application do
    [extra_applications: [:logger, :inets, :ssl]]
  end
end
