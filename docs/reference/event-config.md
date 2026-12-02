# Event config

The `OMOP` spec, [`src/OMOP_MEDS/configs/event_configs.yaml`](https://github.com/rvandewater/OMOP_MEDS/blob/main/src/OMOP_MEDS/configs/event_configs.yaml),
is a [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract#-event-configuration-deep-dive) MESSY file. It has
three parts:

- `etl:`: the run's settings and the OMOP stages around MEDS-Extract's (see [How a run works](pipeline.md));
- `sources:`: where `dataset_key=demo` downloads the MIMIC-IV demo from;
- one block per pre-MEDS table, each with one or more events. Every value is a
    [dftly](https://github.com/mmcdermott/MEDS_extract#-event-configuration-deep-dive) expression over the columns of
    that pre-MEDS table.

## Events per table

| Table (CDM)                                                                                                                                                   | Events                                       | `numeric_value`                    | `text_value`                                     | `unit`                                      |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- | ---------------------------------- | ------------------------------------------------ | ------------------------------------------- |
| `person_birth_death` ([person](https://ohdsi.github.io/CommonDataModel/cdm54.html#person), [death](https://ohdsi.github.io/CommonDataModel/cdm54.html#death)) | `MEDS_BIRTH`, `MEDS_DEATH`, `GENDER//...`    |                                    |                                                  |                                             |
| [`person`](https://ohdsi.github.io/CommonDataModel/cdm54.html#person)                                                                                         | `RACE//...`, `ETHNICITY//...` (static)       |                                    |                                                  |                                             |
| [`visit_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence)                                                                     | `...//start`, `...//end`                     |                                    | care site name (start)                           |                                             |
| [`visit_detail`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail)                                                                             | `VISIT_DETAIL//...//start`, `//end`          |                                    | care site name (start)                           |                                             |
| [`condition_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence)                                                             | `...//start`, `...//end`                     |                                    |                                                  |                                             |
| [`drug_exposure`](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_exposure)                                                                           | `...//start`, `...//end`                     | `quantity` (start)                 | `stop_reason` (end)                              |                                             |
| [`device_exposure`](https://ohdsi.github.io/CommonDataModel/cdm54.html#device_exposure)                                                                       | `...//start`, `...//end`                     | `quantity` (end, else start)       |                                                  |                                             |
| [`procedure_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#procedure_occurrence)                                                             | one event; `...//end` with an end (CDM 5.4+) | `quantity` (not on the end)        |                                                  |                                             |
| [`measurement`](https://ohdsi.github.io/CommonDataModel/cdm54.html#measurement)                                                                               | one event                                    | `value_as_number`                  | value concept name, else verbatim value          | unit concept code, else `unit_source_value` |
| [`observation`](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation)                                                                               | one event                                    | `value_as_number`                  | `value_as_string`, else the value concept's name | unit concept code, else `unit_source_value` |
| [`specimen`](https://ohdsi.github.io/CommonDataModel/cdm54.html#specimen)                                                                                     | one event                                    | `quantity`                         |                                                  | unit concept code, else `unit_source_value` |
| [`note`](https://ohdsi.github.io/CommonDataModel/cdm54.html#note)                                                                                             | one event, `link_id` = `note_id`             |                                    | `note_title`                                     |                                             |
| [`observation_period`](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation_period)                                                                 | `...//start`, `...//end`                     |                                    |                                                  |                                             |
| [`condition_era`](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_era)                                                                           | `CONDITION_ERA//...//start`, `//end`         | `condition_occurrence_count` (end) |                                                  |                                             |
| [`drug_era`](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_era)                                                                                     | `DRUG_ERA//...//start`, `//end`              | `drug_exposure_count` (end)        |                                                  |                                             |
| [`dose_era`](https://ohdsi.github.io/CommonDataModel/cdm54.html#dose_era)                                                                                     | `DOSE_ERA//...//start`, `//end`              | `dose_value`                       |                                                  | unit concept code                           |

Measurements also carry `value_operator`, `range_low` and `range_high`, and drug exposure starts `route`,
`refills` and `days_supply`; see [Lab results and drug details](../convert/values.md). A condition or drug era's
count of occurrences or exposures is known only when the era ends, so only its `//end` event carries it. A device
exposure's `quantity`, the number of devices it used, is likewise known only at its end: it is on the `//end` of an
exposure that ends after it starts, and on the start of one without a later end; see
[Device exposures](../convert/values.md#device-exposures).

Visits and `visit_detail` segments also give their admission source and discharge destination
(`ADMITTED_FROM//...` at the start, `DISCHARGED_TO//...` at the end, see
[Visits](../convert/visits.md#admission-source-and-discharge-destination)), `death` its cause (`DEATH_CAUSE//...`),
and procedures with an end (CDM 5.4+) their end (`...//end`, see [Procedure end](codes.md#procedure-end)).

Codes are described in [How codes are built](codes.md), times in [Time handling](time-handling.md). Every event
also carries `table_name`, and the events of tables with a visit carry `visit_occurrence_id`; the
[extension columns](../getting-started/output.md) list the others.

## The pre-MEDS columns an event can read

The event blocks read the pre-MEDS tables, which have:

- the columns listed in the table's `output_data_cols` in `configs/pre_MEDS/omop_<version>.yaml`;
- `preferred_vocabulary_name`, `preferred_concept_name` and `preferred_concept_id`: the chosen concept's
    `vocabulary_id`, `concept_code` and `concept_id`;
- the `concept_cols` of the concept join, and the `concept_lookup_cols` lookups, e.g. `unit_concept_code` and
    `value_as_concept_name`;
- `preferred_time` for notes, `care_site_name` and `visit_specialty` for visits and visit details,
    `provider_specialty` for the other tables with a `provider_id`, `table_name` for every table.

## The spec

The spec as shipped with this version of the package:

<!-- The fence says YAML, not yaml, so that mdformat's YAML formatter leaves the snippet include alone. -->

??? abstract "`src/OMOP_MEDS/configs/event_configs.yaml`"

    ```YAML
    --8<-- "src/OMOP_MEDS/configs/event_configs.yaml"
    ```

To change it, follow the [custom configs tutorial](../tutorials/custom-config.md).
