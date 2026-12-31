# valkey-cube documentation

Run these commands in `docs/` with [uv](https://docs.astral.sh/uv/). Edit the [English pages](src/index.md) and [Simplified Chinese pages](src/zh/index.md) together. Keep the filenames and navigation order in `zensical.toml` in sync.

## Preview both languages

```sh
uv run --locked zensical serve
```

Open the local URL that Zensical prints.

## Check the site

```sh
uv run --locked zensical build --clean --strict
```

The [Documentation workflow](../.github/workflows/docs.yml) runs this check on documentation pull requests. On `main`, it publishes `docs/site/` to [GitHub Pages](https://eimsound.github.io/valkey-cube/).
