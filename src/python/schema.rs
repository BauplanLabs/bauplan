use pyo3::prelude::*;

#[pymodule(submodule)]
pub mod schema {
    // Refs
    #[pymodule_export]
    use crate::python::branch::PyBranch as Branch;
    #[pymodule_export]
    use crate::python::branch::PyMergeStrategy as MergeStrategy;
    #[pymodule_export]
    use crate::python::tag::PyTag as Tag;

    // Identity
    #[pymodule_export]
    use crate::python::caller_identity::PyCallerIdentity as CallerIdentity;

    // Commits
    #[pymodule_export]
    use crate::python::commit::PyCommit as Commit;

    // Catalog
    #[pymodule_export]
    use crate::python::diff::PyDiffChange as DiffChange;
    #[pymodule_export]
    use crate::python::diff::PyDiffEntry as DiffEntry;
    #[pymodule_export]
    use crate::python::diff::PyEntity as Entity;

    #[pymodule_export]
    use crate::python::namespace::PyNamespace as Namespace;
    #[pymodule_export]
    use crate::python::namespace::PyNamespaceAtCommit as NamespaceAtCommit;
    #[pymodule_export]
    use crate::python::namespace::PyNamespaceWithCommit as NamespaceWithCommit;

    #[pymodule_export]
    use crate::python::namespace::PyNamespaceIdentifier as NamespaceIdentifier;
    #[pymodule_export]
    use crate::python::paginate::PyIteratorAtCommit as IteratorAtCommit;
    #[pymodule_export]
    use crate::python::paginate::PyIteratorBetweenCommits as IteratorBetweenCommits;
    #[pymodule_export]
    use crate::python::table::PyCreateTableKind as CreateTableKind;
    #[pymodule_export]
    use crate::python::table::PyPartitionField as PartitionField;
    #[pymodule_export]
    use crate::python::table::PyPartitionTransform as PartitionTransform;

    #[pymodule_export]
    use crate::python::table::PyTable as Table;
    #[pymodule_export]
    use crate::python::table::PyTableAtCommit as TableAtCommit;
    #[pymodule_export]
    use crate::python::table::PyTableWithCommit as TableWithCommit;

    #[pymodule_export]
    use crate::python::table::PyTableIdentifier as TableIdentifier;
    #[pymodule_export]
    use crate::python::table::PyTableKind as TableKind;

    // Jobs
    #[pymodule_export]
    use crate::python::job::PyCommitRef as CommitRef;
    #[pymodule_export]
    use crate::python::job::PyDiagnostic as Diagnostic;
    #[pymodule_export]
    use crate::python::job::PyJob as Job;
    #[pymodule_export]
    use crate::python::job::PyJobCheck as JobCheck;
    #[pymodule_export]
    use crate::python::job::PyJobFailure as JobFailure;
    #[pymodule_export]
    use crate::python::job::PyJobKind as JobKind;
    #[pymodule_export]
    use crate::python::job::PyJobStatus as JobStatus;
    #[pymodule_export]
    use crate::python::job::PyJobWithTasks as JobWithTasks;
    #[pymodule_export]
    use crate::python::job::PyPresignedUrl as PresignedUrl;
    #[pymodule_export]
    use crate::python::job::PyQueryDetails as QueryDetails;
    #[pymodule_export]
    use crate::python::job::PyRunDetails as RunDetails;
    #[pymodule_export]
    use crate::python::job::PySourceRef as SourceRef;
    #[pymodule_export]
    use crate::python::job::PyTask as Task;
    #[pymodule_export]
    use crate::python::job::PyTaskArtifact as TaskArtifact;
    #[pymodule_export]
    use crate::python::job::PyTaskFailure as TaskFailure;
    #[pymodule_export]
    use crate::python::job::PyTaskKind as TaskKind;
    #[pymodule_export]
    use crate::python::job::PyTaskLogContents as TaskLogContents;
    #[pymodule_export]
    use crate::python::job::PyTaskLogs as TaskLogs;
    #[pymodule_export]
    use crate::python::job::PyTaskStats as TaskStats;
    #[pymodule_export]
    use crate::python::job::PyTaskStatus as TaskStatus;
}
