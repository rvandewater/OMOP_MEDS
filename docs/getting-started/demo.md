# Convert the MIMIC-IV demo

The [MIMIC-IV demo in OMOP](https://physionet.org/content/mimic-iv-demo-omop/0.9/) is a public OMOP CDM 5.3 export
of 100 MIMIC-IV patients, on PhysioNet under the Open Data Commons Open Database License. The `OMOP` spec knows
where to download it, so one command converts it:

```bash
meds-extract-run spec=OMOP output_dir=./demo_meds dataset_key=demo
```

`dataset_key=demo` picks the spec's `demo` source: PhysioNet's project zip (~11 MB). It is downloaded into
`./demo_meds/.meds_extract_run/raw_input`; pass `download_dest_dir=/somewhere/durable` to keep it across runs. The
demo is OMOP CDM 5.3, the default, so `OMOP_VERSION` need not be set.

The download is laid out as PhysioNet ships it. The ETL finds the tables itself: it reads the one directory with a
`person` table (`1_omop_data_csv`), and reads the demo's `2b_`-prefixed vocabulary files (`2b_concept.csv`) under
their OMOP names. Nothing in the download is renamed or modified.

!!! note "What the demo lacks"

    The demo ships only MIMIC's own vocabulary (`2b_concept`, `2b_concept_relationship`, `2b_vocabulary`), not the
    standard OHDSI vocabularies from [Athena](https://athena.ohdsi.org). Many of its codes are MIMIC source
    concepts (`mimiciv_meas_chart//223792`), and concepts it does not ship stay undescribed. Point the ETL at an
    [Athena download](../convert/code-metadata.md#athena-fallback) to describe them: on the demo, this describes
    7,987 of its 8,480 codes.

## Without a download

The repository also has a small checked-in sample of the demo in
[`tests/demo_resources`](https://github.com/rvandewater/OMOP_MEDS/tree/main/tests/demo_resources), with some
synthetic (LLM-generated) data added, and no `concept_relationship` table. It converts offline:

```bash
git clone https://github.com/rvandewater/OMOP_MEDS
meds-extract-run spec=OMOP output_dir=./demo_meds do_download=false \
	input_dir=OMOP_MEDS/tests/demo_resources 'skip_stages=[sumeds_enrich]'
```

`'skip_stages=[sumeds_enrich]'` skips the [suMEDS enrichment](../convert/code-metadata.md#sumeds-enrichment),
which would otherwise download vocabulary packs from GitHub. Quote arguments with brackets: shells such as zsh would
otherwise expand them.

## What you get

```text
demo_meds/
├── data/
│   ├── train/0.parquet
│   ├── tuning/0.parquet
│   └── held_out/0.parquet
├── metadata/
│   ├── codes.parquet
│   ├── dataset.json
│   └── subject_splits.parquet
├── .logs/                # the run's logs, pipeline.log among them
└── .meds_extract_run/    # the synthesized pipeline config, Hydra logs, the download
```

By default a successful run keeps only `data/` and `metadata/` (and the logs): every stage's working output is
deleted, see [Intermediate outputs](../convert/index.md#intermediate-outputs-and-resuming).

Next: [read the output](output.md).
