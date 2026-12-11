"""`limit_subjects` keeps a seeded random sample of persons (`OMOP_MEDS.pre_meds_utils.limit_persons`).

Synthetic person ids only; the pre-MEDS runs on the demo resources are in `tests/test_pre_meds_main.py`.
"""

import polars as pl
import pytest

from OMOP_MEDS.pre_meds_utils import (
    limit_persons,
    splitmix64_mix,
    subject_sample_hash,
    subject_sample_key,
)

N_PERSONS = 10_000


def _persons(ids: list[int | None]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {"person_id": ids, "year_of_birth": [1980] * len(ids)},
        schema={"person_id": pl.Int64, "year_of_birth": pl.Int64},
    )


def _sample(persons: pl.LazyFrame, limit: int, seed: int | None) -> set[int]:
    return set(limit_persons(persons, limit, seed).collect()["person_id"])


@pytest.fixture
def persons() -> pl.LazyFrame:
    return _persons(list(range(1, N_PERSONS + 1)))


def test_same_seed_gives_the_same_persons_whatever_the_row_order(persons):
    shuffled = persons.collect().sample(fraction=1, shuffle=True, seed=3).lazy()
    reversed_ = persons.reverse()

    first = _sample(persons, 100, seed=0)

    assert len(first) == 100
    assert _sample(persons, 100, seed=0) == first
    assert _sample(shuffled, 100, seed=0) == first
    assert _sample(reversed_, 100, seed=0) == first


def test_different_seeds_give_different_persons(persons):
    samples = [frozenset(_sample(persons, 100, seed)) for seed in (0, 1, 2, -1)]

    assert len(set(samples)) == len(samples)
    # Two samples of 100 out of 10,000 share about one person.
    assert all(len(samples[0] & s) < 20 for s in samples[1:])


def test_smaller_sample_is_a_subset_of_a_larger_one(persons):
    sizes = (1, 10, 100, 1_000)
    samples = [_sample(persons, n, seed=5) for n in sizes]

    assert [len(s) for s in samples] == list(sizes)
    assert all(small <= large for small, large in zip(samples, samples[1:]))


def test_sample_is_spread_over_the_ids_not_the_lowest(persons):
    sample = _sample(persons, 1_000, seed=0)

    assert sample != set(range(1, 1_001))
    assert 0.9 * N_PERSONS / 2 < sum(sample) / len(sample) < 1.1 * N_PERSONS / 2


def test_null_seed_keeps_the_first_rows_in_file_order(persons):
    shuffled = persons.collect().sample(fraction=1, shuffle=True, seed=3)

    kept = limit_persons(shuffled.lazy(), 5, seed=None).collect()

    assert kept["person_id"].to_list() == shuffled["person_id"].head(5).to_list()


@pytest.mark.parametrize("seed", [0, 7, None])
def test_limit_zero_keeps_everyone(persons, seed):
    assert _sample(persons, 0, seed) == set(range(1, N_PERSONS + 1))


def test_limit_above_the_number_of_persons_keeps_everyone(persons):
    assert len(_sample(persons, 2 * N_PERSONS, seed=0)) == N_PERSONS


def test_negative_large_and_null_ids_are_handled():
    ids = [-(2**63), -5, -1, 0, 1, 2**62, 2**63 - 1, None]
    persons = _persons(ids)

    everyone = _sample(persons, len(ids), seed=0)
    hashes = (
        persons.select(subject_sample_hash(pl.col("person_id"), 0))
        .collect()
        .to_series()
    )

    assert everyone == set(ids) - {None}
    assert hashes.drop_nulls().n_unique() == len(ids) - 1
    # The Polars expression matches the plain-Python reference on the ids as unsigned 64-bit values.
    key = subject_sample_key(0)
    assert hashes.to_list() == [
        None if i is None else splitmix64_mix(i % 2**64 + key) for i in ids
    ]


def test_persons_with_several_rows_count_once_and_keep_every_row():
    ids = [i for i in range(1, 201) for _ in range(i % 3 + 1)]
    persons = _persons(ids)

    kept = limit_persons(persons, 50, seed=0).collect()

    assert kept["person_id"].n_unique() == 50
    assert kept.height == sum(ids.count(i) for i in set(kept["person_id"]))


def test_non_integer_person_ids_are_cast():
    as_int = _sample(_persons(list(range(1, 101))), 10, seed=0)
    as_string = pl.LazyFrame({"person_id": [str(i) for i in range(1, 101)]})

    assert {int(i) for i in _sample(as_string, 10, seed=0)} == as_int


@pytest.mark.parametrize("seed", ["7", 1.5, True])
def test_seed_must_be_an_integer(persons, seed):
    with pytest.raises(ValueError, match="limit_subjects_seed must be an integer"):
        limit_persons(persons, 10, seed)


def test_selection_stays_lazy(persons):
    assert isinstance(limit_persons(persons, 10, seed=0), pl.LazyFrame)
