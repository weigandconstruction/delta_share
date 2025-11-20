defmodule DeltaShare.MixProject do
  use Mix.Project

  def project do
    [
      app: :delta_share,
      version: "0.1.0",
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      description: description(),
      package: package(),
      docs: docs(),
      source_url: "https://github.com/weigandconstruction/delta_share",
      homepage_url: "https://github.com/weigandconstruction/delta_share"
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger]
    ]
  end

  def cli do
    [
      preferred_envs: [precommit: :test]
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:adbc, "~> 0.8", optional: true},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false},
      {:explorer, "~> 0.10", optional: true},
      {:jason, "~> 1.4"},
      {:nimble_options, "~> 1.0", optional: true},
      {:req, "~> 0.5"},
      {:plug, "~> 1.16", only: :test}
    ]
  end

  defp description do
    """
    Elixir client for the Delta Sharing protocol - an open protocol for secure
    real-time exchange of large datasets. 100% compliant with Delta Sharing Protocol v1,
    supporting table snapshots, change data feed, time travel, and predicate pushdown.
    """
  end

  defp package do
    [
      name: "delta_share",
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => "https://github.com/weigandconstruction/delta_share",
        "Delta Sharing Protocol" => "https://github.com/delta-io/delta-sharing"
      },
      maintainers: ["Nate Todd"]
    ]
  end

  defp docs do
    [
      main: "DeltaShare",
      extras: ["README.md"],
      groups_for_modules: [
        Core: [
          DeltaShare,
          DeltaShare.Client,
          DeltaShare.Profile,
          DeltaShare.Error
        ],
        Types: [
          DeltaShare.Types,
          DeltaShare.Types.Share,
          DeltaShare.Types.Schema,
          DeltaShare.Types.Table,
          DeltaShare.Types.File,
          DeltaShare.Types.Protocol,
          DeltaShare.Types.Metadata,
          DeltaShare.Types.TableSnapshot,
          DeltaShare.Types.Action,
          DeltaShare.Types.ChangeDataFeed,
          DeltaShare.Types.EndStreamAction
        ],
        Internal: [
          DeltaShare.Query
        ]
      ]
    ]
  end

  defp aliases do
    [
      precommit: [
        "compile --warning-as-errors",
        "deps.unlock --unused",
        "format",
        "credo --strict",
        "test"
      ]
    ]
  end
end
