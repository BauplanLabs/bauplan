from datetime import datetime
from pathlib import Path
from typing import Final, Generic, Literal, TypeVar, final

import pyarrow
from typing_extensions import disjoint_base

__all__ = [
    "Branch",
    "CallerIdentity",
    "Commit",
    "CommitRef",
    "CreateTableKind",
    "Diagnostic",
    "DiffChange",
    "DiffEntry",
    "Entity",
    "IteratorAtCommit",
    "IteratorBetweenCommits",
    "Job",
    "JobCheck",
    "JobFailure",
    "JobKind",
    "JobStatus",
    "JobWithTasks",
    "MergeStrategy",
    "Namespace",
    "NamespaceAtCommit",
    "NamespaceIdentifier",
    "NamespaceWithCommit",
    "PartitionField",
    "PartitionTransform",
    "PresignedUrl",
    "QueryDetails",
    "RunDetails",
    "SourceRef",
    "Table",
    "TableAtCommit",
    "TableIdentifier",
    "TableKind",
    "TableWithCommit",
    "Tag",
    "Task",
    "TaskArtifact",
    "TaskFailure",
    "TaskKind",
    "TaskLogContents",
    "TaskLogs",
    "TaskStats",
    "TaskStatus",
]

_T = TypeVar("_T")

@final
class Branch:
    """
    A data branch, used to isolate data changes before merging into main.
    """
    @property
    def commit_hash(self, /) -> str:
        """
        The hash of the commit the branch points to.
        """
    @property
    def created_at(self, /) -> datetime:
        """
        When the branch was created.
        """
    @property
    def name(self, /) -> str:
        """
        The name of the branch.
        """
    @property
    def updated_at(self, /) -> datetime:
        """
        When the branch last moved.
        """

@final
class CallerIdentity:
    """
    The identity the client acts as.
    """
    @property
    def username(self, /) -> str:
        """
        The username of the caller.
        """

@final
class Commit:
    """
    A commit in the catalog history.
    """
    @property
    def author_email(self, /) -> str | None:
        """
        The author's email, if known.
        """
    @property
    def author_name(self, /) -> str:
        """
        The author's display name.
        """
    @property
    def authored_at(self, /) -> datetime:
        """
        When the commit was authored.
        """
    @property
    def committed_at(self, /) -> datetime:
        """
        When the commit was committed.
        """
    @property
    def committer_email(self, /) -> str | None:
        """
        The committer's email, if known.
        """
    @property
    def committer_name(self, /) -> str:
        """
        The committer's display name.
        """
    @property
    def hash(self, /) -> str:
        """
        The commit hash.
        """
    @property
    def merge_parent_hash(self, /) -> str | None:
        """
        The hash of the commit merged in, only on merge commits.
        """
    @property
    def message(self, /) -> str:
        """
        The full commit message.
        """
    @property
    def parent_hash(self, /) -> str | None:
        """
        The parent commit hash, `None` only on the root commit.
        """
    @property
    def properties(self, /) -> dict[str, str]:
        """
        The properties of the commit.
        """
    @property
    def title(self, /) -> str:
        """
        The commit title, the first line of the message.
        """

@final
class CommitRef:
    """
    A commit in a catalog.
    """
    @property
    def catalog(self, /) -> str: ...
    @property
    def commit_hash(self, /) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...

@disjoint_base
class CreateTableKind:
    """
    The kind of a new table. It is one of `CreateTableKind.IcebergManaged` or
    `CreateTableKind.IcebergExternal`.
    """
    @final
    class IcebergExternal(CreateTableKind):
        """
        A read-only iceberg table whose metadata and data files live outside
        bauplan.
        """

        __match_args__: Final = ("metadata_location",)
        def __new__(
            cls, /, metadata_location: str
        ) -> CreateTableKind.IcebergExternal: ...
        @property
        def metadata_location(self, /) -> str:
            """
            The location of the metadata file, in object storage and outside
            the warehouse.
            """

    @final
    class IcebergManaged(CreateTableKind):
        """
        An empty iceberg table that bauplan manages.
        """

        __match_args__: Final = ("schema", "partitions", "doc")
        def __new__(
            cls,
            /,
            schema: pyarrow.Schema,
            partitions: list[PartitionField] = ...,
            doc: str | None = None,
        ) -> CreateTableKind.IcebergManaged: ...
        @property
        def doc(self, /) -> str | None:
            """
            The documentation of the table.
            """
        @property
        def partitions(self, /) -> list[PartitionField]:
            """
            The partition fields.
            """
        @property
        def schema(self, /) -> pyarrow.Schema:
            """
            The columns of the table, a `pyarrow.Schema`.
            """

@final
class Diagnostic:
    """
    An error, warning or tip about the submitted code.
    """
    @property
    def help(self, /) -> str | None: ...
    @property
    def kind(self, /) -> Literal["error", "warning", "tip"]: ...
    @property
    def message(self, /) -> str: ...
    @property
    def source(self, /) -> list[SourceRef]: ...

@disjoint_base
class DiffChange:
    """
    How an entity changes from `from_ref` to `to_ref`. It is one of
    `DiffChange.Added`, `DiffChange.Removed`, `DiffChange.Changed`,
    `DiffChange.Renamed` or `DiffChange.Unknown`.
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __ne__(self, value: object, /) -> bool: ...
    @final
    class Added(DiffChange):
        """
        Only at `to_ref`.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> DiffChange.Added: ...

    @final
    class Changed(DiffChange):
        """
        At both refs, but it changed.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> DiffChange.Changed: ...

    @final
    class Removed(DiffChange):
        """
        Only at `from_ref`.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> DiffChange.Removed: ...

    @final
    class Renamed(DiffChange):
        """
        At `to_ref` with a new name.
        """

        __match_args__: Final = ("from_name",)
        def __new__(cls, /, from_name: str) -> DiffChange.Renamed: ...
        @property
        def from_name(self, /) -> str:
            """
            The name at `from_ref`.
            """

    @final
    class Unknown(DiffChange):
        """
        A kind of change this client does not know yet.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> DiffChange.Unknown: ...

@final
class DiffEntry:
    """
    A table or a namespace that differs between the two refs, and how.
    """
    @property
    def change(self, /) -> DiffChange:
        """
        How it changes from `from_ref` to `to_ref`.
        """
    @property
    def entity(self, /) -> Entity:
        """
        The table or the namespace.
        """

@disjoint_base
class Entity:
    """
    An entity of the catalog, like a table or a namespace.
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __ne__(self, value: object, /) -> bool: ...
    @final
    class Namespace(Entity):
        """
        A namespace.
        """

        __match_args__: Final = ("name",)
        def __new__(cls, /, name: str) -> Entity.Namespace: ...
        @property
        def name(self, /) -> str:
            """
            The name of the namespace.
            """

    @final
    class Table(Entity):
        """
        A table.
        """

        __match_args__: Final = ("name",)
        def __new__(cls, /, name: str) -> Entity.Table: ...
        @property
        def name(self, /) -> str:
            """
            The full name of the table, `namespace.table`.
            """

    @final
    class Unknown(Entity):
        """
        A kind of entity this client does not know yet.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> Entity.Unknown: ...

@final
class IteratorAtCommit(Generic[_T]):
    """
    An iterator that reads all its pages at one commit, so the list does not
    change if the ref moves.
    """
    def __iter__(self, /) -> IteratorAtCommit[_T]: ...
    def __next__(self, /) -> _T: ...
    @property
    def commit_hash(self, /) -> str:
        """
        The hash of the commit the list is read at.
        """

@final
class IteratorBetweenCommits(Generic[_T]):
    """
    An iterator that reads all its pages at the same two commits, so the
    diff does not change if the refs move.
    """
    def __iter__(self, /) -> IteratorBetweenCommits[_T]: ...
    def __next__(self, /) -> _T: ...
    @property
    def from_commit_hash(self, /) -> str:
        """
        The hash of the commit at `from_ref`.
        """
    @property
    def to_commit_hash(self, /) -> str:
        """
        The hash of the commit at `to_ref`.
        """

@disjoint_base
class Job:
    """
    A pipeline run or a SQL query.
    """
    @property
    def created_at(self, /) -> datetime:
        """
        When the job was created.
        """
    @property
    def deadline(self, /) -> datetime | None:
        """
        When the job must stop, if a deadline was set.
        """
    @property
    def diagnostics(self, /) -> list[Diagnostic]:
        """
        Diagnostics from the planner.
        """
    @property
    def failed_task_id(self, /) -> str | None:
        """
        The ID of a failed task if `failure` is `JobFailure.TASK`, otherwise `None`.
        """
    @property
    def failure(self, /) -> JobFailure | None:
        """
        Why the job failed, or `None` if its status is not `FAILED`.
        """
    @property
    def finished_at(self, /) -> datetime | None:
        """
        When the job finished.
        """
    @property
    def id(self, /) -> str:
        """
        The job ID.
        """
    @property
    def kind(self, /) -> JobKind:
        """
        The kind of job.
        """
    @property
    def priority(self, /) -> int:
        """
        The priority of the job, from 1 to 10, where 10 is the highest.
        """
    @property
    def query(self, /) -> QueryDetails | None:
        """
        The query details, or `None` for other jobs.
        """
    @property
    def run(self, /) -> RunDetails | None:
        """
        The run details, or `None` for other jobs.
        """
    @property
    def status(self, /) -> JobStatus:
        """
        The current status of the job.
        """

@final
class JobCheck:
    """
    The result of checking a project without creating a job.
    """
    @property
    def diagnostics(self, /) -> list[Diagnostic]:
        """
        Errors, warnings and tips from the planner.
        """
    @property
    def success(self, /) -> bool:
        """
        Whether the planner could plan the project.
        """

@final
class JobFailure:
    """
    Why a job failed.
    """

    BRANCH_HEAD_CHANGED: Final[JobFailure]
    INTERNAL: Final[JobFailure]
    MERGE_CONFLICT: Final[JobFailure]
    PLANNING: Final[JobFailure]
    TASK: Final[JobFailure]
    UNKNOWN: Final[JobFailure]
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __int__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...

@final
class JobKind:
    """
    The kind of a job.
    """

    QUERY: Final[JobKind]
    RUN: Final[JobKind]
    UNKNOWN: Final[JobKind]
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __int__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...

@final
class JobStatus:
    """
    The execution status of a job.
    """

    CANCELLED: Final[JobStatus]
    COMPLETED: Final[JobStatus]
    FAILED: Final[JobStatus]
    RUNNING: Final[JobStatus]
    UNKNOWN: Final[JobStatus]
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __int__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...

@final
class JobWithTasks(Job):
    """
    A job with its execution plan.
    """
    @property
    def tasks(self, /) -> list[Task]: ...

@disjoint_base
class MergeStrategy:
    """
    How a merge applies the changes of the source. `MergeStrategy.Squash` makes
    one commit with all the changes, and it takes an optional commit `message`.
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
    @final
    class Squash(MergeStrategy):
        """
        One commit with all the changes of the source.
        """

        __match_args__: Final = ("message",)
        def __new__(cls, /, message: str | None = None) -> MergeStrategy.Squash: ...
        @property
        def message(self, /) -> str | None:
            """
            Optional, the commit message. Without it, the commit message is
            `Merge {from_ref} into {into_branch}`.
            """

@disjoint_base
class Namespace:
    """
    A namespace is a container for organizing tables.
    """
    @property
    def name(self, /) -> str:
        """
        The name of the namespace.
        """

@final
class NamespaceAtCommit(Namespace):
    """
    A namespace at a ref.
    """
    @property
    def commit_hash(self, /) -> str:
        """
        The hash of the commit the namespace was read at.
        """

@final
class NamespaceWithCommit(Namespace):
    """
    A namespace returned by a write.
    """
    @property
    def commit(self, /) -> Commit:
        """
        The head of the target branch after the write.
        """

@final
class NamespaceIdentifier:
    """
    A namespace in a list. A namespace is a container for organizing tables.
    """
    @property
    def name(self, /) -> str:
        """
        The name of the namespace.
        """

@final
class PartitionField:
    """
    A partition field of a table.
    """
    def __new__(cls, /, name: str, transform: PartitionTransform) -> PartitionField: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
    @property
    def name(self, /) -> str:
        """
        The field the table is partitioned by.
        """
    @property
    def transform(self, /) -> PartitionTransform:
        """
        The partition transform.
        """

@disjoint_base
class PartitionTransform:
    """
    How a partition field derives its value from the column. It is one of
    `PartitionTransform.Identity`, `PartitionTransform.Year`,
    `PartitionTransform.Month`, `PartitionTransform.Day`,
    `PartitionTransform.Hour`, `PartitionTransform.Bucket`,
    `PartitionTransform.Truncate`, `PartitionTransform.Void` or
    `PartitionTransform.Unknown`.
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
    @final
    class Bucket(PartitionTransform):
        """
        A hash of the value, in `num_buckets` buckets.
        """

        __match_args__: Final = ("num_buckets",)
        def __new__(cls, /, num_buckets: int) -> PartitionTransform.Bucket: ...
        @property
        def num_buckets(self, /) -> int:
            """
            The number of buckets.
            """

    @final
    class Day(PartitionTransform):
        """
        The day of a date or a timestamp.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Day: ...

    @final
    class Hour(PartitionTransform):
        """
        The hour of a timestamp.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Hour: ...

    @final
    class Identity(PartitionTransform):
        """
        The value of the column.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Identity: ...

    @final
    class Month(PartitionTransform):
        """
        The month of a date or a timestamp.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Month: ...

    @final
    class Truncate(PartitionTransform):
        """
        The value truncated to `width`.
        """

        __match_args__: Final = ("width",)
        def __new__(cls, /, width: int) -> PartitionTransform.Truncate: ...
        @property
        def width(self, /) -> int:
            """
            The width to truncate to.
            """

    @final
    class Unknown(PartitionTransform):
        """
        A transform this client does not know yet.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Unknown: ...

    @final
    class Void(PartitionTransform):
        """
        Always null, for a partition field that is no longer used.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Void: ...

    @final
    class Year(PartitionTransform):
        """
        The year of a date or a timestamp.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> PartitionTransform.Year: ...

@final
class PresignedUrl:
    """
    A presigned URL for downloading a file from storage.
    """
    @property
    def url(self, /) -> str: ...
    @property
    def expires_at(self, /) -> datetime:
        """
        When the URL expires.
        """

@final
class QueryDetails:
    """
    A SQL query and the commit it reads from.
    """
    @property
    def sql(self, /) -> str: ...
    @property
    def catalog(self, /) -> str: ...
    @property
    def ref(self, /) -> str: ...
    @property
    def namespace(self, /) -> str | None: ...
    @property
    def base_commit(self, /) -> CommitRef | None:
        """
        The commit resolved at planning time, if known.
        """
    @property
    def cache(self, /) -> bool: ...

@final
class RunDetails:
    """
    A pipeline run and the commits it reads and writes.
    """
    @property
    def snapshot_id(self, /) -> str: ...
    @property
    def catalog(self, /) -> str: ...
    @property
    def ref(self, /) -> str: ...
    @property
    def namespace(self, /) -> str | None: ...
    @property
    def base_commit(self, /) -> CommitRef | None:
        """
        The commit resolved at planning time, if known.
        """
    @property
    def parameters(self, /) -> dict[str, object]: ...
    @property
    def cache(self, /) -> bool: ...
    @property
    def dry_run(self, /) -> bool: ...
    @property
    def skip_expectations(self, /) -> bool: ...
    @property
    def preview(self, /) -> bool: ...
    @property
    def live(self, /) -> bool: ...
    @property
    def commit_message(self, /) -> str | None: ...
    @property
    def expected_head(self, /) -> str | None: ...
    @property
    def transaction_branch(self, /) -> str | None: ...
    @property
    def commit(self, /) -> CommitRef | None:
        """
        The commit produced by the run, if any.
        """

@final
class SourceRef:
    """
    A location in a source file.
    """
    @property
    def filepath(self, /) -> Path: ...
    @property
    def label(self, /) -> str: ...
    @property
    def span(self, /) -> tuple[int, int]:
        """
        Start and end byte offsets, excluding the end.
        """

@disjoint_base
class Table:
    """
    A table in the lake.
    """
    @property
    def created_at(self, /) -> datetime | None:
        """
        When the table was created, only for the tables that record it.
        """
    @property
    def doc(self, /) -> str | None:
        """
        The documentation of the table.
        """
    @property
    def kind(self, /) -> TableKind:
        """
        The kind of table and, when known, the location of its metadata file.
        """
    @property
    def name(self, /) -> str:
        """
        The full name of the table, `namespace.table`.
        """
    @property
    def partitions(self, /) -> list[PartitionField]:
        """
        The partition fields.
        """
    @property
    def records(self, /) -> int | None:
        """
        The number of records, if the current snapshot has the totals.
        """
    @property
    def schema(self, /) -> pyarrow.Schema:
        """
        The schema of the table, a `pyarrow.Schema`.
        """
    @property
    def size(self, /) -> int | None:
        """
        The size of the data files in bytes, if the current snapshot has the
        totals.
        """
    @property
    def updated_at(self, /) -> datetime:
        """
        When the table was last written.
        """

@final
class TableAtCommit(Table):
    """
    A table at a ref.
    """
    @property
    def commit_hash(self, /) -> str:
        """
        The hash of the commit the table was read at.
        """

@final
class TableWithCommit(Table):
    """
    A table returned by a write.
    """
    @property
    def commit(self, /) -> Commit:
        """
        The head of the target branch after the write.
        """

@final
class TableIdentifier:
    """
    A table in a list.
    """
    @property
    def name(self, /) -> str:
        """
        The full name of the table, `namespace.table`.
        """

@disjoint_base
class TableKind:
    """
    The kind of a table. It is one of `TableKind.IcebergManaged`,
    `TableKind.IcebergExternal`, `TableKind.IcebergExternalParquet` or
    `TableKind.Unknown`. All of them except `TableKind.Unknown` have the
    `metadata_location` of the table.
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
    @final
    class IcebergExternal(TableKind):
        """
        A read-only iceberg table whose metadata and data files live outside
        bauplan.
        """

        __match_args__: Final = ("metadata_location",)
        def __new__(cls, /, metadata_location: str) -> TableKind.IcebergExternal: ...
        @property
        def metadata_location(self, /) -> str:
            """
            The location of the current metadata file.
            """

    @final
    class IcebergExternalParquet(TableKind):
        """
        A read-only iceberg table whose metadata bauplan writes, over parquet
        files that live outside bauplan.
        """

        __match_args__: Final = ("metadata_location",)
        def __new__(
            cls, /, metadata_location: str
        ) -> TableKind.IcebergExternalParquet: ...
        @property
        def metadata_location(self, /) -> str:
            """
            The location of the current metadata file.
            """

    @final
    class IcebergManaged(TableKind):
        """
        An iceberg table whose files bauplan writes and owns.
        """

        __match_args__: Final = ("metadata_location",)
        def __new__(cls, /, metadata_location: str) -> TableKind.IcebergManaged: ...
        @property
        def metadata_location(self, /) -> str:
            """
            The location of the current metadata file.
            """

    @final
    class Unknown(TableKind):
        """
        A kind this client does not know yet.
        """

        __match_args__: Final = ()
        def __new__(cls, /) -> TableKind.Unknown: ...

@final
class Tag:
    """
    A human-readable name that points to a specific commit in the data lake.
    Tags are often used to mark important milestones in the data lake
    history, such as releases or experiments.
    """
    @property
    def commit_hash(self, /) -> str:
        """
        The hash of the commit the tag points to.
        """
    @property
    def created_at(self, /) -> datetime:
        """
        When the tag was created.
        """
    @property
    def name(self, /) -> str:
        """
        The name of the tag.
        """
    @property
    def updated_at(self, /) -> datetime:
        """
        When the tag was last updated.
        """

@final
class Task:
    """
    A task in a job's execution plan.
    """
    @property
    def created_at(self, /) -> datetime: ...
    @property
    def description(self, /) -> str: ...
    @property
    def error(self, /) -> Diagnostic | None:
        """
        The diagnostic for a failure in user code.
        """
    @property
    def exit_code(self, /) -> int | None: ...
    @property
    def failure(self, /) -> TaskFailure | None:
        """
        Why the task failed, or `None` if its status is not `FAILED`.
        """
    @property
    def finished_at(self, /) -> datetime | None: ...
    @property
    def id(self, /) -> str: ...
    @property
    def inputs(self, /) -> list[TaskArtifact]: ...
    @property
    def kind(self, /) -> TaskKind: ...
    @property
    def longbow_public_key(self, /) -> str | None:
        """
        The Longbow public key, in z32, for streaming stdout and stderr.
        Only returned when creating a run, for tasks that execute user code.
        """
    @property
    def outputs(self, /) -> list[TaskArtifact]: ...
    @property
    def provenance(self, /) -> list[SourceRef]:
        """
        The declarations in the code snapshot the task derives from.
        """
    @property
    def scheduled_at(self, /) -> datetime | None: ...
    @property
    def started_at(self, /) -> datetime | None: ...
    @property
    def stats(self, /) -> TaskStats: ...
    @property
    def status(self, /) -> TaskStatus: ...

@final
class TaskArtifact:
    """
    An artifact a task reads or writes.
    """
    @property
    def id(self, /) -> str: ...
    @property
    def schema(self, /) -> pyarrow.Schema:
        """
        The schema of the artifact, a `pyarrow.Schema`.
        """

@final
class TaskFailure:
    """
    Why a task failed.
    """

    EXPECTATION_FAILED: Final[TaskFailure]
    INTERNAL: Final[TaskFailure]
    UNKNOWN: Final[TaskFailure]
    USER: Final[TaskFailure]
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __int__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...

@final
class TaskKind:
    """
    The kind of a task.
    """

    PYTHON_EXPECTATION: Final[TaskKind]
    PYTHON_MODEL: Final[TaskKind]
    SQL: Final[TaskKind]
    TABLE_WRITE: Final[TaskKind]
    UNKNOWN: Final[TaskKind]
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __int__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...

@final
class TaskLogContents:
    """
    A task's stdout and stderr as text.
    """
    @property
    def stderr(self, /) -> str: ...
    @property
    def stdout(self, /) -> str: ...

@final
class TaskLogs:
    """
    Presigned URLs for a task's stdout and stderr.
    """
    @property
    def stderr(self, /) -> PresignedUrl: ...
    @property
    def stdout(self, /) -> PresignedUrl: ...

@final
class TaskStats:
    """
    Resource usage of a task. Unavailable metrics are `None`.
    """
    @property
    def cpu_time_ms(self, /) -> int | None: ...
    @property
    def memory_avg_bytes(self, /) -> int | None: ...
    @property
    def memory_peak_bytes(self, /) -> int | None: ...

@final
class TaskStatus:
    """
    The status of a task.
    """

    CACHED: Final[TaskStatus]
    CANCELLED: Final[TaskStatus]
    COMPLETED: Final[TaskStatus]
    FAILED: Final[TaskStatus]
    PENDING: Final[TaskStatus]
    RUNNING: Final[TaskStatus]
    UNKNOWN: Final[TaskStatus]
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __int__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
