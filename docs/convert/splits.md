# Subject splits

MEDS-Extract's `split_and_shard_subjects` stage assigns every subject (OMOP `person_id`) to one split, written to
`metadata/subject_splits.parquet` and used as the directory names under `data/`. By default:

| Split      | Share | Use                                                 |
| ---------- | ----- | --------------------------------------------------- |
| `train`    | 80%   | model training                                      |
| `tuning`   | 10%   | hyperparameter tuning and early stopping            |
| `held_out` | 10%   | final evaluation; never look at it while developing |

The split is random with seed 1, so the same input gives the same split. Splits are by subject, so all events of a
person stay in one split. The [MEDS schema](https://github.com/Medical-Event-Data-Standard/meds#the-subjectsplitschema-schema)
names these three splits.

## Change the seed

```bash
meds-extract-run spec=OMOP ... "overrides=['seed=7']"
```

## Change the fractions

The fractions are a spec option. Copy the spec (see the [custom configs tutorial](../tutorials/custom-config.md))
and set them in its `etl:` block:

```yaml
etl:
  split_fracs: {train: 0.6, tuning: 0.2, held_out: 0.2}
```

## Fixed extra held-out sets

To keep given subjects out of the random split, e.g. a prospective test set or a later admission cohort, give
MEDS-Extract a JSON file that maps split names to subject IDs, in the spec's `etl:` block:

```yaml
etl:
  external_splits_json_fp: /path/to/splits.json # {"prospective": [123, 456, ...]}
```

Those subjects get their named split; the others are split as above.

## What is recorded

`dataset.json` records the split settings under `omop_meds.splits`: `split_fracs`, `seed`, `n_subjects_per_shard`
and whether external splits were given (never their path). See [Provenance](provenance.md).
