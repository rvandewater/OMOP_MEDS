# Install

```bash
pip install OMOP_MEDS
```

This installs [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) (which brings
[MEDS-Transforms](https://github.com/mmcdermott/MEDS_transforms)), [suMEDS](https://github.com/rvandewater/SumMEDS)
and [`omop_schema`](https://github.com/rvandewater/omop_schema). Use a virtual environment, and run
`meds-extract-run` from it: MEDS-Transforms starts every stage as `MEDS_transform-stage`, found on `PATH`, so run it
from the activated environment this package is installed in (or with `uv run`).

## Requirements

Python `>=3.11.4,<3.14`, the range MEDS-Extract 0.9 supports: its Hydra command line fails on Python 3.14
([MEDS_extract#248](https://github.com/mmcdermott/MEDS_extract/issues/248)), and its archive extraction on
3.11.0–3.11.3 ([MEDS_extract#217](https://github.com/mmcdermott/MEDS_extract/issues/217)). The MEDS conversion runs
on MEDS-Extract 0.9.2 and MEDS-Transforms 0.7.3, with suMEDS 0.6.11 and `omop_schema` 0.2.0 or later, which reads
the Parquet footers of sharded tables in parallel (fast on shared filesystems such as GPFS).

## Optional extras

| Extra                          | Adds                                                                        | Use it for                                                                                               |
| ------------------------------ | --------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `OMOP_MEDS[local_parallelism]` | [hydra-joblib-launcher](https://hydra.cc/docs/plugins/joblib_launcher/)     | [parallel stages on one machine](../convert/large-datasets.md#parallel-workers)                          |
| `OMOP_MEDS[slurm_parallelism]` | [hydra-submitit-launcher](https://hydra.cc/docs/plugins/submitit_launcher/) | [parallel stages on SLURM](../convert/large-datasets.md#slurm)                                           |
| `OMOP_MEDS[large_data]`        | `polars[rt64]`                                                              | [frames beyond the default Polars limit of 2³² rows](../convert/large-datasets.md#memory-and-row-counts) |
| `OMOP_MEDS[redivis]`           | MEDS-Extract's `redivis` download source                                    | [INSPECT and EHRSHOT](../convert/redivis.md)                                                             |
| `OMOP_MEDS[tests]`, `[dev]`    | pytest, pre-commit                                                          | [development](../contributing.md)                                                                        |
| `OMOP_MEDS[docs]`              | MkDocs, Material for MkDocs, mkdocstrings                                   | building this site                                                                                       |

```bash
pip install 'OMOP_MEDS[local_parallelism]' # quote the brackets in zsh
```

## Check the install

```bash
meds-extract-run --help
python -c "import OMOP_MEDS; print(OMOP_MEDS.__version__)"
```

Next: [convert the MIMIC-IV demo](demo.md).
