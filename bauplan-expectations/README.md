# Overview

This package, `bauplan_expectations`, contains standard expectations to test data artifacts
in a Bauplan pipeline. Each function takes a `pyarrow.Table` and returns a boolean.

Version 0.1 is a copy of `bauplan.standard_expectations`. To migrate, declare the package as a
dependency of the expectation and import from `bauplan_expectations`:

```python
from typing import Annotated

import bauplan
import pyarrow


@bauplan.expectation()
@bauplan.python("3.13", pip={"bauplan-expectations": "0.1.0"})
def test_no_null_ids(
    data: Annotated[pyarrow.Table, bauplan.Model("customers")],
) -> bool:
    from bauplan_expectations import expect_column_no_nulls

    return expect_column_no_nulls(data, "id")
```
