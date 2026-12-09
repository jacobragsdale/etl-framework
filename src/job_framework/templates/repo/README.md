# {repo}

Batch jobs on job-framework. Each job is a folder in `jobs/`, and its `job.py` is the whole contract: who owns it,
what it reads, what it writes and how, and the transform between them.

## Start

```sh
uv sync
uv run pytest                               # every job's contract tests, on its fixture: no database needed
uv run job run {job} --fixture              # run it on its fixture, in dev
uv run job run {job} --fixture --publish    # and write dev's Parquet tables, in warehouse/
cp .env.example .env                        # then fill in what this machine reads
```

`uv run job docs` lists the framework's docs; `uv run job docs tutorial` starts with the tutorial.

## Production

The image runs `job run JOB --as-of DATE --publish` in the `prod` section of `environments.toml`. `uv run job
manifest --output manifest.json` describes every job for a scheduler. Build the image with the commit, which every run
records: `docker build --build-arg GIT_SHA=$(git rev-parse HEAD) .`
