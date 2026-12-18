from typing import Annotated

import bauplan
import pyarrow
from bauplan import (
    Float64,
    Model,
    TableField,
    TableSchema,
)
from models import QueryModelSchema


class TripMilesPushdown(TableSchema):
    """The single column the expectation reads from query_model."""

    trip_miles: Annotated[
        Float64 | None, TableField(lineage=QueryModelSchema["trip_miles"])
    ]


@bauplan.expectation()
@bauplan.python("3.11")
def test_trip_miles_mean(
    data: Annotated[
        pyarrow.Table,
        Model("query_model", projection_schema=TripMilesPushdown),
    ],
) -> bool:
    import pyarrow.compute as pc

    return pc.mean(data["trip_miles"]).as_py() > 0.0
