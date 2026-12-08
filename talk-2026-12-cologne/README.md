# Talk demo — Stop Copy-Pasting Your Pipelines

Live demo of the talk at the Power Platform & Fabric User Group Cologne (8 Dec 2026),
[slides and talk page on datadave.dev](https://datadave.dev/talks/metadata-driven-pipeline-orchestration/).
The example pipeline of the series, plus one source added live: `products.parquet`.

```
demo/pipeline.yaml       starting point: customer, orders, employee → silver → gold
demo/data/               sample CSVs (orders carry a product_id); products.parquet is generated
demo/notebooks/          the SQL / PySpark logic, one output table per file
demo/after/              the live change: two YAML blocks and the new fact_sales.py
deploy/deploy.py         sets everything up in a Fabric workspace
deploy/run_local.py      the same run on a laptop
```

## Set it up in Fabric

Needs a Fabric workspace (a trial works), `az login` into its tenant and [`uv`](https://docs.astral.sh/uv/).
The REST helpers are part 3's (`../pipeline-engineering-part-3/deploy/fabric.py`).

```bash
export WS=<workspace id>
uv run --with "pipetree-meta==0.1.1" --with pyarrow python deploy/deploy.py deploy --workspace $WS
```

That creates the schema-enabled lakehouse `talk_demo`, uploads `demo/` to its `Files/`,
generates `Files/data/products.parquet`, and creates the notebook `talk_demo` with the
lakehouse attached. Open the notebook, run its cells: install, run, check.

## The live change

1. Add the two blocks from `demo/after/pipeline-additions.yaml` to `demo/pipeline.yaml`.
2. Replace `demo/notebooks/gold/fact_sales.py` with `demo/after/fact_sales.py`.
3. `uv run --with "pipetree-meta==0.1.1" --with pyarrow python deploy/deploy.py sync --workspace $WS`
4. Run the notebook's run cell again: `bronze.products` joins the tree, with an edge to
   `gold.fact_sales` that nobody declared. The next cell shows revenue by category.

`git diff demo/` is the whole change.

## Start over

```bash
uv run --with "pipetree-meta==0.1.1" --with pyarrow python deploy/deploy.py reset --workspace $WS
git checkout demo/
```

`reset` deletes the lakehouse and the notebook and deploys again.

## Locally

`uv run --with "pipetree-meta[spark]==0.1.1" python deploy/run_local.py` (needs Java).
