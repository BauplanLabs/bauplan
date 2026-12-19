use arrow_array::RecordBatchIterator;
use arrow_schema::SchemaRef;
use futures::{StreamExt, executor::block_on_stream};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use pyo3_arrow::{PyRecordBatchReader, ffi::to_schema_pycapsule};

use super::{Batches, PyJobWithTasks};

/// A query job and a single-use Arrow stream.
///
/// Pass the result to an Arrow consumer or use `to_arrow()` with PyArrow.
/// The job remains available after the stream closes.
#[pyclass(module = "bauplan")]
pub(crate) struct QueryResult {
    /// The job as returned when the query was submitted.
    #[pyo3(get)]
    job: Py<PyJobWithTasks>,
    reader: Option<PyRecordBatchReader>,
}

fn closed_stream() -> PyErr {
    PyValueError::new_err("Query stream is closed or already consumed")
}

impl QueryResult {
    pub(super) fn new(job: Py<PyJobWithTasks>, schema: SchemaRef, batches: Batches) -> Self {
        let reader = RecordBatchIterator::new(block_on_stream(batches.fuse()), schema);
        Self {
            job,
            reader: Some(PyRecordBatchReader::new(Box::new(reader))),
        }
    }
}

#[pymethods]
impl QueryResult {
    // DuckDB can request the schema more than once before consuming the stream.
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let reader = self.reader.as_ref().ok_or_else(closed_stream)?;
        Ok(to_schema_pycapsule(py, reader.schema_ref()?.as_ref())?)
    }

    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let reader = self.reader.take().ok_or_else(closed_stream)?;
        reader
            .into_pyobject(py)?
            .call_method1("__arrow_c_stream__", (requested_schema,))
    }

    /// Transfer the stream to a `pyarrow.RecordBatchReader`. Close the reader when done.
    ///
    /// ```python
    /// #! result: bauplan.QueryResult = ...  # type: ignore[assignment]
    /// with result.to_arrow() as reader:
    ///     for batch in reader:
    ///         print(batch.num_rows)
    /// ```
    #[pyo3(signature = () -> "pyarrow.RecordBatchReader")]
    fn to_arrow<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        slf.py()
            .import("pyarrow")?
            .getattr("RecordBatchReader")?
            .call_method1("from_stream", (slf,))
    }

    /// Release the stream unless an Arrow consumer has already taken it.
    fn close(&mut self) {
        self.reader = None;
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyResult<PyRef<'_, Self>> {
        slf.reader.as_ref().ok_or_else(closed_stream)?;
        Ok(slf)
    }

    fn __exit__(
        &mut self,
        _exc_type: &Bound<'_, PyAny>,
        _exc: &Bound<'_, PyAny>,
        _tb: &Bound<'_, PyAny>,
    ) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_schema::ArrowError;
    use futures::stream;
    use pyo3::types::PyDict;

    use super::*;

    fn batch() -> Result<RecordBatch, ArrowError> {
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        RecordBatch::try_from_iter([("id", ids)])
    }

    fn job(py: Python<'_>) -> PyResult<Py<PyJobWithTasks>> {
        let job = serde_json::from_value(serde_json::json!({
            "id": "j",
            "status": "running",
            "priority": 7,
            "deadline": null,
            "created_at": "2026-01-01T00:00:00Z",
            "diagnostics": [],
            "query": {
                "sql": "select id from sales.orders",
                "base_commit": {"catalog": "sales", "commit_hash": "abc"}
            },
            "tasks": []
        }))
        .unwrap();
        PyJobWithTasks::new(py, job)
    }

    #[test]
    fn dropping_the_reader_releases_unread_batches() -> anyhow::Result<()> {
        let batch = batch()?;
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let batches = stream::iter([Ok(batch.clone()), Ok(batch.clone())]).inspect(move |_| {
            count.fetch_add(1, Ordering::Relaxed);
        });

        Python::initialize();
        let mut reader = Python::attach(|py| {
            let mut result = QueryResult::new(job(py)?, batch.schema(), batches.boxed());
            let capsule = result.__arrow_c_stream__(py, None)?;
            PyRecordBatchReader::from_arrow_pycapsule(capsule.cast()?)?.into_reader()
        })?;
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(reader.next().unwrap()?, batch);
        drop(reader);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(Arc::strong_count(&reads), 1);
        Ok(())
    }

    #[test]
    #[ignore = "requires the Python dev dependencies on PYTHONPATH"]
    fn arrow_consumers() -> anyhow::Result<()> {
        let batch = batch()?;
        let error = ArrowError::ComputeError("failed to read batch".into());
        let failed = stream::iter([Ok(batch.clone()), Err(error)]);
        Python::initialize();
        Python::attach(|py| -> PyResult<()> {
            let vars = PyDict::new(py);
            let job = job(py)?;
            let result = |batches| QueryResult::new(job.clone_ref(py), batch.schema(), batches);
            for name in ["arrow", "table", "polars", "duck", "closed"] {
                let batches = stream::iter([Ok(batch.clone()), Ok(batch.clone())]);
                vars.set_item(name, result(batches.boxed()))?;
            }
            vars.set_item("empty", result(stream::empty().boxed()))?;
            vars.set_item("failed", result(failed.boxed()))?;

            py.run(
                c"
import duckdb
import polars as pl
import pyarrow as pa
import pytest

job = table.job
with pytest.raises(AttributeError):
    table.job = None
assert job.id == 'j'
assert job.query.sql == 'select id from sales.orders'
assert job.query.base_commit.commit_hash == 'abc'
assert pa.table(table).to_pydict() == {'id': [1, 2, 1, 2]}
assert table.job is job
with pytest.raises(ValueError):
    table.to_arrow()

with arrow as result:
    reader = result.to_arrow()
with reader:
    assert reader.read_all().to_pydict() == {'id': [1, 2, 1, 2]}
with pytest.raises(ValueError):
    arrow.to_arrow()

closed.close()
assert closed.job.id == 'j'
with pytest.raises(ValueError):
    closed.__arrow_c_stream__()

assert pl.scan_arrow_c_stream(polars).collect()['id'].to_list() == [1, 2, 1, 2]
with duckdb.connect() as con:
    assert con.from_arrow(duck).fetchall() == [(1,), (2,), (1,), (2,)]

with pa.RecordBatchReader.from_stream(empty) as reader:
    assert reader.schema.names == ['id']
    assert reader.read_all().num_rows == 0

with failed.to_arrow() as reader:
    assert next(reader).num_rows == 2
    with pytest.raises(pa.ArrowException, match='failed to read batch'):
        next(reader)
",
                Some(&vars),
                None,
            )
        })?;
        Ok(())
    }
}
