"""Calls the project's own state-level survey rules, so there is one copy of them."""

from docspec_function import table_function
import pandas as pd

from eavs.state_topic_metrics import (
    compute_confirmation_notice_state_ratios,
    compute_dropbox_metrics,
    compute_equipment_and_pollworker_metrics,
    compute_mail_curing_metrics,
    compute_sdr_metrics,
    compute_uocava_metrics,
)

KEYS = ["Year", "State_Abbr"]


@table_function
def state_survey_ratios(tables, parameters):
    # A column the survey file doesn't have arrives empty. The rules expect it to be absent.
    survey, codes = (
        tables[name].to_pandas().dropna(axis=1, how="all") for name in ("survey", "answer_codes")
    )
    years = sorted(int(year) for year in survey["Year"].unique() if year >= 2020)
    columns = [*KEYS, *parameters["columns"]]
    if not years:
        return pd.DataFrame(columns=columns)
    options = {"sentinels": None if codes.empty else codes, "years": years}
    parts = [
        compute_uocava_metrics(survey, **options)[0],
        compute_sdr_metrics(survey, **options),
        compute_equipment_and_pollworker_metrics(survey, **options),
        compute_confirmation_notice_state_ratios(survey, **options).reset_index(),
    ]
    # The survey added these questions in 2022.
    recent = [year for year in years if year >= 2022]
    if recent:
        options["years"] = recent
        parts += [
            compute_mail_curing_metrics(survey, **options),
            compute_dropbox_metrics(survey, **options),
        ]
    result = survey.loc[survey["Year"].isin(years), KEYS].drop_duplicates()
    for part in parts:
        new = [name for name in part.columns if name not in result.columns]
        result = result.merge(part[[*KEYS, *new]], on=KEYS, how="left")
    return result.reindex(columns=columns)
