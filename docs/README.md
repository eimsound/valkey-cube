# valkey-cube documentation

Read the guides in [English](src/index.md) or [简体中文](src/zh/index.md). Zensical builds the English site (`zensical.toml` → `site/`) and the Simplified Chinese site (`zensical.zh.toml` → `site/zh/`) as separate localized sites wired together with the header language switcher.

## Preview a change

Run these commands in `docs/` with [uv](https://docs.astral.sh/uv/) installed.

```sh
# Preview the English site
uv run --locked zensical serve -f zensical.toml

# Preview the Simplified Chinese site
uv run --locked zensical serve -f zensical.zh.toml
```

To preview both languages together with working cross-language links, build both sites and serve `site/`:

```sh
uv run --locked zensical build -f zensical.toml --clean --strict
uv run --locked zensical build -f zensical.zh.toml --clean --strict
uv run python -m http.server --directory site 8000
```

Edit the Markdown files in `src/` and their translations in `src/zh/`. Keep filenames and navigation order in sync across `zensical.toml` and `zensical.zh.toml`.

## Check the site

```sh
uv run --locked zensical build -f zensical.toml --clean --strict
uv run --locked zensical build -f zensical.zh.toml --clean --strict
```

Build the English site first (`site/`) and the Chinese site second (`site/zh/`). The [Documentation workflow](../.github/workflows/docs.yml) runs this check on documentation pull requests. On `main`, it publishes `docs/site/` to [GitHub Pages](https://eimsound.github.io/valkey-cube/).
