# pyspark-template

Template repository for Python Spark jobs that run on Oleander-managed Spark.

The repository uses:

- `uv` for local Python dependency management
- `entrypoint.py` as the Spark job entrypoint
- `mylib/` for Python modules that are packaged as `pyFiles`
- Docker to build the deployment virtual environment artifact

It targets Oleander's Spark runtime: Spark 4.1.4, Iceberg 1.12.0 and Python 3.12.

You can rename `entrypoint.py` and `mylib/` to fit your job layout.
If you rename `mylib/`, update `PYFILES_MODULE` in `spark-job.mk` so `make pyfiles` zips the right package.

## Manage dependencies with uv

Install the current project and dev dependencies locally:

```bash
uv sync --dev
```

Add a new runtime dependency:

```bash
uv add <package>
```

Add a new dev dependency:

```bash
uv add --dev <package>
```

After changing dependencies, commit both `pyproject.toml` and `uv.lock`.

## Build artifacts

Build both deployment artifacts:

```bash
make
```

Outputs:

- `out/pyfiles.zip`
- `out/environment.tar.gz`

`make pyfiles` uses `PYFILES_MODULE` from `spark-job.mk`, defaulting to `mylib`.

Build artifacts individually:

```bash
make pyfiles
make environment
```

The virtual environment must match the Python and CPU architecture the job runs on.
The default, `linux/arm64`, matches Oleander-managed Spark. For your own Kubernetes
cluster with amd64 nodes, build with:

```bash
make rebuild DOCKER_PLATFORM=linux/amd64
```

Rebuild from scratch:

```bash
make rebuild
```

## Run locally

`./pyspark.sh` opens a PySpark shell and `./spark-submit.sh entrypoint.py` runs the job, both
with your Oleander catalogs attached. They need Java 17 or 21 and the `oleander` CLI 1.0 or
later:

```bash
uv sync --dev
source .venv/bin/activate
./pyspark.sh
```

## Deploy with the oleander CLI

Sign in first if needed:

```bash
oleander login
```

Build the artifacts:

```bash
make
```

Upload the Spark job entrypoint together with the Python module archive and virtual environment:

```bash
oleander spark jobs upload entrypoint.py \
  --py-files out/pyfiles.zip \
  --virtualenv out/environment.tar.gz
```

Submit the uploaded job:

```bash
oleander spark jobs submit entrypoint.py \
  --namespace <namespace> \
  --name <job-name>
```

The command waits for the run to finish. Pass `--no-wait` to return once it is submitted.

Adjust `--namespace`, `--name`, and any other submit options for your job.
