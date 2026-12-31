from collections.abc import Iterator
from typing import Any

import pyarrow as pa

from bauplan.exceptions import QueryResultError
from bauplan.schema import JobWithTasks


def rows(reader: pa.RecordBatchReader, job: JobWithTasks) -> Iterator[dict[str, Any]]:
    with reader:
        while True:
            try:
                batch = next(reader)
                values = batch.to_pylist()
            except StopIteration:
                return
            except (pa.ArrowException, OverflowError, ValueError) as err:
                raise QueryResultError(str(err), job) from err
            yield from values
            # Release these rows before converting the next batch.
            del values
