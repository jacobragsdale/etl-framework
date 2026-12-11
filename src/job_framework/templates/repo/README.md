# {repo}

Batch jobs on job-framework. Each job is a folder in `jobs/`, and its `job.py` is the whole contract: who owns it,
what it reads, what it writes and how, and the transform between them.

## Start

```sh
uv sync
uv run pytest                               # every job's contract tests, on its fixture: no database needed
uv run job run {job} --fixture              # run it on its fixture, in dev
uv run job run {job} --fixture --publish    # and write dev's Parquet tables, in warehouse/
cp .env.example .env                        # non-secret selectors; run `ficore auth login` for desktop Key Vault secrets
```

`uv run job docs` lists the framework's docs; `uv run job docs tutorial` starts with the tutorial.

## Production

The image runs `job run JOB --as-of DATE --publish` in the `prod` section of `environments.toml`. Export the manifest
in `prod` so it lists production's variables and secrets:

```sh
FI_ENVIRONMENT=prod uv run job manifest --output manifest.json
```

Build the image with the commit and image reference, which every run records:

```sh
docker build --build-arg GIT_SHA=$(git rev-parse HEAD) --build-arg IMAGE=contoso.azurecr.io/{repo}:$(git rev-parse --short HEAD) .
```
