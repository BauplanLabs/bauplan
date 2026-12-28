"""Data quality expectations for the telemetry Silver table.

These checks validate the output of the Bronze -> Silver transformation:
- No null values in key columns (dateTime, signal, value)
"""

from typing import Annotated

import bauplan
import pyarrow as pa

from bauplan import Model
from bauplan.standard_expectations import expect_column_no_nulls


@bauplan.expectation()
@bauplan.python("3.13")
def test_no_null_datetime(
    data: Annotated[pa.Table, Model("signal_clean")],
) -> bool:
    return expect_column_no_nulls(data, "dateTime")


@bauplan.expectation()
@bauplan.python("3.13")
def test_no_null_signal(
    data: Annotated[pa.Table, Model("signal_clean")],
) -> bool:
    return expect_column_no_nulls(data, "signal")


@bauplan.expectation()
@bauplan.python("3.13")
def test_no_null_value(
    data: Annotated[pa.Table, Model("signal_clean")],
) -> bool:
    return expect_column_no_nulls(data, "value")
