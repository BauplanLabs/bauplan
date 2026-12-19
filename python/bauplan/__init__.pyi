__version__: str

from bauplan_sdk_types import (
    Any,
    Binary,
    Bool,
    Date32,
    Date64,
    Float64,
    Int32,
    Int64,
    Model,
    ModelCacheStrategy,
    ModelMaterializationStrategy,
    Parameter,
    String,
    TableField,
    TableSchema,
    TimestampMicro,
    TimestampMicroUTC,
    TimestampNano,
    TimestampNanoUTC,
    expectation,
    model,
    python,
)

# Submodules.
from bauplan import exceptions, schema, state
from bauplan.schema import (
    Branch,
    CallerIdentity,
    Commit,
    CreateTableKind,
    DiffEntry,
    IteratorAtCommit,
    IteratorBetweenCommits,
    Job,
    JobCheck,
    JobFailure,
    JobKind,
    JobStatus,
    JobWithTasks,
    MergeStrategy,
    NamespaceAtCommit,
    NamespaceIdentifier,
    NamespaceWithCommit,
    PartitionField,
    PartitionTransform,
    PresignedUrl,
    Table,
    TableAtCommit,
    TableIdentifier,
    TableWithCommit,
    Tag,
    TaskFailure,
    TaskKind,
    TaskLogContents,
    TaskLogs,
    TaskStatus,
)
from bauplan.state import (
    ExternalTableCreateState,
    TableCreatePlanApplyState,
    TableCreatePlanState,
    TableDataImportState,
)

__all__ = [
    "Any",
    "Binary",
    "Bool",
    "Client",
    "CreateTableKind",
    "Date32",
    "Date64",
    "Float64",
    "Int32",
    "Int64",
    "JobFailure",
    "JobKind",
    "JobStatus",
    "MergeStrategy",
    "Model",
    "ModelCacheStrategy",
    "ModelMaterializationStrategy",
    "Parameter",
    "PartitionField",
    "PartitionTransform",
    "QueryResult",
    "String",
    "TableField",
    "TableSchema",
    "TaskFailure",
    "TaskKind",
    "TaskStatus",
    "TimestampMicro",
    "TimestampMicroUTC",
    "TimestampNano",
    "TimestampNanoUTC",
    "__version__",
    "exceptions",
    "expectation",
    "model",
    "python",
    "schema",
    "state",
]

import logging
import pathlib
import typing
import zipfile
from typing import Literal, final, overload

import pyarrow

@final
class Client:
    """
    A client for the Bauplan API.

    #### Using the client

    ```python
    import bauplan
    client = bauplan.Client()

    result = client.query("SELECT avg(Age) AS average_age FROM bauplan.titanic", ref="main")
    table = result.to_arrow().read_all()
    ```

    #### Notes on authentication

    ```python
    # by default, authenticate from BAUPLAN_API_KEY >> BAUPLAN_PROFILE >> ~/.bauplan/config.yaml
    client = bauplan.Client()
    # client used ~/.bauplan/config.yaml profile 'default'

    import os
    os.environ['BAUPLAN_PROFILE'] = "someprofile"
    client = bauplan.Client()
    # >> client now uses profile 'someprofile'

    os.environ['BAUPLAN_API_KEY'] = "mykey"
    client = bauplan.Client()
    # >> client now authenticates with api_key value "mykey", because api key > profile

    # specify authentication directly - this supersedes BAUPLAN_API_KEY in the environment
    client = bauplan.Client(api_key='MY_KEY')

    # specify a profile from ~/.bauplan/config.yaml - this supersedes BAUPLAN_PROFILE in the environment
    client = bauplan.Client(profile='default')
    ```

    #### Handling Exceptions

    When the API reports an error we recognize, we raise a subclass of
    `bauplan.exceptions.BauplanAPIError`, such as `TableNotFoundError`.
    Each method lists the ones it raises, and every method can also raise
    `InternalError` and `ServiceUnavailableError`.

    We raise Python's built-in `TimeoutError` if the client times out during
    an HTTP request or while opening the query result stream. Catch it
    separately from `bauplan.exceptions.BauplanError`.

    Every HTTP error is a `bauplan.exceptions.BauplanStatusError`, with the `status` of
    the response. For an error without a type we know, like a 502 from a proxy or an
    error added after this release, we raise `BauplanStatusError` itself. To retry a
    temporary error, catch `BauplanStatusError` and check its `status`, like 502, 503
    or 504.

    If planning a run or query fails, `bauplan.exceptions.PlanningFailedError`
    gives you the `job_id` and `diagnostics`.

    When you wait for a job with `run(detach=False)`, `wait_for_job`, `query` or
    `query_to_*`, we raise `bauplan.exceptions.JobFailedError` if the job fails
    or `bauplan.exceptions.JobCancelledError` if it's cancelled. The server
    also cancels jobs that exceed their deadline. Use `get_job` to inspect
    a job in any state.

    If the query completed but we can't open, read or export its results,
    we raise `bauplan.exceptions.QueryResultError`. Once you pass the stream
    to an Arrow library, that library reports any errors while reading it.

    All three exceptions inherit from `bauplan.exceptions.BauplanJobError`
    and include the job and its tasks in `exc.job`.

    If the server reports a final status this client doesn't recognize, we
    raise `bauplan.exceptions.BauplanJobError` itself with the job in `exc.job`.

    HTTP errors, client-side timeouts and filesystem errors can still raise
    their usual exceptions. When available, `exc.job` contains the last known
    state of the job. Use `get_job()` to retrieve its current state.

    #### Logging

    You can use python's standard logging apparatus to tap logs from the client:

    ```python
    import logging

    # Enable debug logs from the Bauplan client.
    logging.basicConfig()
    logging.getLogger("bauplan").setLevel(logging.DEBUG)

    client = bauplan.Client()
    client.query("SELECT count(*) FROM bauplan.titanic", ref="main").to_arrow().read_all()
    ```

    #### Pagination

    Methods like `list_branches` and `list_tables` return a lazy paginating iterator:

    ```python
    #! client = bauplan.Client()
    for branch in client.list_branches():
        ...
    ```

    As a general rule, you should try to avoid eagerly evaluating them, as the lists can be very large.

    ```python
    #! client = bauplan.Client()
    # Don't do this!
    branches = list(client.list_branches())
    ```

    ## Examples

    ```python
    client = bauplan.Client()
    job = client.run("./my_pipeline", ref="username.dev_branch")
    try:
        job = client.wait_for_job(job.id)
    except bauplan.exceptions.JobFailedError as exc:
        print(exc.job.failure)
    ```

    Parameters:
        profile: The name of the Bauplan configuration profile to use.
        config_file_path: The path to the Bauplan config file. If not provided, we use ~/.bauplan/config.yaml. If provided, we ignore environment variables.
        api_key: Your Bauplan API key. If not provided, we use `BAUPLAN_API_KEY`, then the key configured in the profile.
        catalog: The name of the catalog to use. If not provided, we use `BAUPLAN_CATALOG`, then the catalog configured in the profile, then `default`.
        client_timeout: Timeout in seconds for each HTTP request. Must be positive. Defaults to `30`.
    """
    def __new__(
        cls,
        /,
        *,
        profile: str | None = None,
        config_file_path: str | None = None,
        api_key: str | None = None,
        catalog: str | None = None,
        client_timeout: int = 30,
    ) -> Client: ...
    def apply_table_creation_plan(
        self,
        /,
        plan: TableCreatePlanState | str,
        *,
        args: dict[str, str] | None = None,
        priority: int | None = None,
        client_timeout: int | None = None,
    ) -> TableCreatePlanApplyState:
        """
        Apply a plan for creating a table. It is done automatically during the
        table plan creation if no schema conflicts exist. Otherwise, if schema
        conflicts exist, then this function is used to apply them after the
        schema conflicts are resolved. The most common schema conflict is two
        parquet files with the same column name but different datatypes.

        ```python
        import bauplan
        client = bauplan.Client()

        plan_state = client.plan_table_creation(
            table='my_table',
            search_uri='s3://my-bucket/data/*.parquet',
            branch='main',
            namespace='my_namespace',
        )
        if plan_state.error:
            raise RuntimeError(f"Planning failed: {plan_state.error}")

        if plan_state.can_auto_apply:
            # No schema conflicts - the table was already created automatically.
            print("Table created automatically (no conflicts)")
        else:
            # Schema conflicts detected (e.g. same column name, different types across files).
            # Inspect and resolve the plan YAML, then apply manually.
            print(plan_state.plan)  # review/edit the schema plan
            apply_state = client.apply_table_creation_plan(
                plan=plan_state,
                priority=5,
                client_timeout=30,
            )
            if apply_state.error:
                raise RuntimeError(f"Apply failed: {apply_state.error}")
            print(f"Table created after conflict resolution: {apply_state.job_status}")
        ```

        Parameters:
            plan: The plan to apply.
            args: dict of arbitrary args to pass to the backend.
            priority: Optional job priority (1-10, where 10 is highest priority).
            client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 1800 seconds.
        Returns:
            A `bauplan.state.TableCreatePlanApplyState` object.

        Raises:
            `bauplan.exceptions.TableCreatePlanApplyStatusError`: if the table creation plan apply fails.
        """
    def cancel_job(self, /, job_id: str) -> Job:
        """
        Cancel a job and return the updated job.

        If the job has already finished, its status stays unchanged.

        ```python
        #! my_job: bauplan.schema.Job = ...  # ty: ignore[invalid-assignment]
        import bauplan
        client = bauplan.Client()

        job = client.cancel_job(my_job.id)
        print(job.status)
        ```

        Parameters:
            job_id: The ID of the job to cancel.
        Returns:
            A `bauplan.schema.Job` object.

        Raises:
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
            `bauplan.exceptions.ForbiddenError`: if the user can't cancel jobs.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def check(
        self,
        /,
        project_dir: str,
        ref: str,
        *,
        namespace: str | None = None,
        parameters: dict[str, str | int | float | bool] | None = None,
    ) -> JobCheck:
        """
        Check a project for errors and warnings without running it.

        ```python
        #! client = bauplan.Client()
        result = client.check("./etl_pipelines/daily_sales", ref="username.dev_branch")
        print(result.diagnostics)
        ```

        Parameters:
            project_dir: The directory containing `bauplan_project.yml` or `bauplan_project.yaml`.
            ref: The ref, a branch, a tag or a commit hash.
            namespace: The namespace for unqualified table names. Defaults to `bauplan`.
            parameters: Parameters for SQL and Python models.
        Returns:
            A `bauplan.schema.JobCheck` with any errors, warnings and tips from the planner.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot check the project.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when we can't read the project, create its snapshot or communicate with the server.
        """
    def clone_table(
        self,
        /,
        from_table: str,
        into_table: str,
        *,
        from_ref: str,
        into_branch: str,
        replace: bool = False,
        commit_message: str | None = None,
        expected_head: str | None = None,
    ) -> TableWithCommit:
        """
        Clone a table without copying its data.

        ```python
        import bauplan
        client = bauplan.Client()

        table = client.clone_table(
            'raw_data.orders', 'staging.orders', from_ref='main', into_branch='username.feature'
        )
        ```

        Parameters:
            from_table: The full name of the source table, `namespace.table`.
            into_table: The full name of the clone, `namespace.table`. The namespace must exist.
            from_ref: The ref to take the table from, a branch, a tag or a commit hash.
            into_branch: The branch to create the clone on.
            replace: If set to `True`, replace `into_table` if it exists. Use the same name for both tables to restore the table from `from_ref`.
            commit_message: Optional, the commit message. Without it, the server writes one for the operation.
            expected_head: Optional, clone only if the branch points to this commit hash.
        Returns:
            The cloned `bauplan.schema.TableWithCommit`. Its `commit` is the head of the branch if no change was needed.

        Raises:
            `bauplan.exceptions.FromTableNotFoundError`: if `from_table` does not exist at `from_ref`.
            `bauplan.exceptions.FromRefNotFoundError`: if `from_ref` does not exist.
            `bauplan.exceptions.NameConflictError`: if `into_table` exists and `replace` is not set.
            `bauplan.exceptions.NamespaceNotFoundError`: if the destination namespace does not exist on the branch.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.ForbiddenError`: if the user can't write on the branch.
            `bauplan.exceptions.BadRequestError`: if a table name or `from_ref` is not valid.
            `bauplan.exceptions.UnsupportedTableKindError`: if the source table cannot be cloned.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    @overload
    def create_branch(
        self, /, branch: str, from_ref: str, *, if_not_exists: Literal[False] = False
    ) -> Branch: ...
    @overload
    def create_branch(
        self, /, branch: str, from_ref: str, *, if_not_exists: bool
    ) -> Branch | None: ...
    def create_branch(
        self, /, branch: str, from_ref: str, *, if_not_exists: bool = False
    ) -> Branch | None:
        """
        Create a branch at a ref. The name of the branch should start with
        the username, `username.branch_name`, otherwise non-admin users can't
        create it.

        ```python
        import bauplan
        client = bauplan.Client()

        branch = client.create_branch('username.feature', 'main', if_not_exists=True)
        ```

        Parameters:
            branch: The name of the new branch.
            from_ref: The ref to start from, a branch, a tag or a commit hash.
            if_not_exists: If set to `True`, a branch with the same name is not an error.
        Returns:
            The created `bauplan.schema.Branch`, or `None` when a branch with the same name exists and `if_not_exists` is set.

        Raises:
            `bauplan.exceptions.BranchNameConflictError`: if a branch with the same name exists.
            `bauplan.exceptions.TagNameConflictError`: if a tag with the same name exists.
            `bauplan.exceptions.FromRefNotFoundError`: if the ref to start from does not exist.
            `bauplan.exceptions.ForbiddenError`: if the user can't create the branch.
            `bauplan.exceptions.BadRequestError`: if the name or `from_ref` is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def create_external_table_from_parquet(
        self,
        /,
        table: str,
        search_patterns: list[str],
        *,
        branch: str | None = None,
        namespace: str | None = None,
        overwrite: bool = False,
        args: dict[str, str] | None = None,
        priority: int | None = None,
        client_timeout: int | None = None,
        detach: bool = False,
    ) -> ExternalTableCreateState:
        """
        Creates an external table from files in your object storage.

        ```python
        import bauplan
        client = bauplan.Client()

        # Create from S3 files
        state = client.create_external_table_from_parquet(
            table='my_external_table',
            search_patterns=['s3://path1/to/my/files/*.parquet', 's3://path2/to/my/file/f1.parquet'],
            branch='my_branch_name',
        )

        if state.error:
            print(f"Error: {state.error}")
        else:
            print(f"External table created: {state.ctx.table_name}")
        ```

        Parameters:
            table: The name of the external table to create.
            search_patterns: List of search_patterns for files to create the external table from. Must resolve to parquet files
            branch: Branch in which to create the table.
            namespace: Namespace of the table. If not specified, namespace will be inferred from table name or default settings.
            overwrite: Whether to delete and recreate the table if it already exists.
            args: dict of arbitrary args to pass to the backend.
            priority: Optional job priority (1-10, where 10 is highest priority).
            client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 1800 seconds.
            detach: Whether to detach the job and return immediately without waiting for the job to finish.

        Returns:
            A `bauplan.state.ExternalTableCreateState` object.
        """
    @overload
    def create_namespace(
        self,
        /,
        namespace: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_not_exists: Literal[False] = False,
    ) -> NamespaceWithCommit: ...
    @overload
    def create_namespace(
        self,
        /,
        namespace: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_not_exists: bool,
    ) -> NamespaceWithCommit | None: ...
    def create_namespace(
        self,
        /,
        namespace: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_not_exists: bool = False,
    ) -> NamespaceWithCommit | None:
        """
        Create a namespace on a branch.

        ```python
        import bauplan
        client = bauplan.Client()

        namespace = client.create_namespace('raw_data', 'username.feature', if_not_exists=True)
        ```

        Parameters:
            namespace: The name of the new namespace.
            branch: The branch to create the namespace on.
            commit_message: Optional, the commit message. Without it, the server writes one for the operation.
            expected_head: Optional, create only if the branch points to this commit hash.
            if_not_exists: If set to `True`, a namespace or a table with the same name is not an error.
        Returns:
            The new `bauplan.schema.NamespaceWithCommit` or `None` when the name is in use and `if_not_exists` is set.

        Raises:
            `bauplan.exceptions.NameConflictError`: if a namespace or a table with the same name exists.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.ForbiddenError`: if the user can't create the namespace.
            `bauplan.exceptions.BadRequestError`: if the name is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def create_table(
        self,
        /,
        table: str,
        kind: CreateTableKind,
        branch: str,
        *,
        expected_head: str | None = None,
    ) -> TableWithCommit:
        """
        Create a table.

        ```python
        import bauplan
        import pyarrow as pa
        client = bauplan.Client()

        table = client.create_table(
            'raw_data.orders',
            bauplan.CreateTableKind.IcebergManaged(
                pa.schema([('id', pa.int64()), ('created_at', pa.timestamp('us'))]),
                partitions=[bauplan.PartitionField('created_at', bauplan.PartitionTransform.Day())],
            ),
            'username.feature',
        )

        table = client.create_table(
            'raw_data.events',
            bauplan.CreateTableKind.IcebergExternal('s3://my-bucket/events/metadata/00001-abc123.metadata.json'),
            'username.feature',
        )
        ```

        Parameters:
            table: The full name of the table, `namespace.table`. The namespace must exist.
            kind: The kind of the table to create, a `bauplan.schema.CreateTableKind`.
            branch: The branch to create the table on.
            expected_head: Optional, create only if the branch points to this commit hash.
        Returns:
            The new `bauplan.schema.TableWithCommit`.

        Raises:
            `bauplan.exceptions.NameConflictError`: if a namespace or a table with the same name exists.
            `bauplan.exceptions.NamespaceNotFoundError`: if the namespace does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.ForbiddenError`: if the user can't write on the branch.
            `bauplan.exceptions.BadRequestError`: if the name or the kind are not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
            `ValueError`: if the schema is not an arrow schema, or a partition transform is `PartitionTransform.Unknown`.
        """
    def create_table_from_search_uri(
        self,
        /,
        table: str,
        search_uri: str,
        *,
        branch: str | None = None,
        namespace: str | None = None,
        partitioned_by: str | None = None,
        replace: bool | None = None,
        args: dict[str, str] | None = None,
        priority: int | None = None,
        client_timeout: int | None = None,
    ) -> Table:
        """
        Create a table from an object storage location.

        This operation will attempt to create a table based on schemas of N
        parquet files found by a given search uri. This is a two step operation using
        `Client.plan_table_creation` and `Client.apply_table_creation_plan`.

        ```python
        import bauplan
        client = bauplan.Client()

        table = client.create_table_from_search_uri(
            table='my_table_name',
            search_uri='s3://path/to/my/files/*.parquet',
            branch='my_branch_name',
        )
        ```

        To specify partitioning, use the `partitioned_by` parameter:

        ```python
        import bauplan

        client = bauplan.Client()

        # Create a partitioned table
        table = client.create_table_from_search_uri(
            table='my_partitioned_table',
            search_uri='s3://your-bucket/data/*.parquet',
            partitioned_by="hour(tpep_pickup_datetime), PULocationID",
            branch='my_branch'
        )
        ```

        Parameters:
            table: The table which will be created.
            search_uri: The location of the files to scan for schema.
            branch: The branch name in which to create the table.
            namespace: Optional argument specifying the namespace. If not specified, it will be inferred based on table location or the default.
            partitioned_by: Optional argument specifying the table partitioning.
            replace: Replace the table if it already exists.
            args: dict of arbitrary args to pass to the backend.
            priority: Optional job priority (1-10, where 10 is highest priority).
            client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 1800 seconds.
        Returns:
            The created `bauplan.schema.Table`.

        Raises:
            `bauplan.exceptions.TableCreatePlanStatusError`: if the table creation plan fails.
            `bauplan.exceptions.TableCreatePlanApplyStatusError`: if the table creation plan apply fails.
        """
    @overload
    def create_tag(
        self, /, tag: str, from_ref: str, *, if_not_exists: Literal[False] = False
    ) -> Tag: ...
    @overload
    def create_tag(
        self, /, tag: str, from_ref: str, *, if_not_exists: bool
    ) -> Tag | None: ...
    def create_tag(
        self, /, tag: str, from_ref: str, *, if_not_exists: bool = False
    ) -> Tag | None:
        """
        Create a tag at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        tag = client.create_tag('v1.0', 'main', if_not_exists=True)
        ```

        Parameters:
            tag: The name of the new tag.
            from_ref: The ref to tag, a branch, a tag or a commit hash.
            if_not_exists: If set to `True`, a tag with the same name is not an error.
        Returns:
            The created `bauplan.schema.Tag`, or `None` when a tag with the same name exists and `if_not_exists` is set.

        Raises:
            `bauplan.exceptions.TagNameConflictError`: if a tag with the same name exists.
            `bauplan.exceptions.BranchNameConflictError`: if a branch with the same name exists.
            `bauplan.exceptions.FromRefNotFoundError`: if the ref to tag does not exist.
            `bauplan.exceptions.ForbiddenError`: if the user can't create the tag.
            `bauplan.exceptions.BadRequestError`: if the name or `from_ref` is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def delete_branch(
        self,
        /,
        branch: str,
        *,
        expected_head: str | None = None,
        if_exists: bool = False,
    ) -> None:
        """
        Delete a branch.

        ```python
        import bauplan
        client = bauplan.Client()

        client.delete_branch('username.feature', if_exists=True)
        ```

        Parameters:
            branch: The name of the branch.
            expected_head: Optional, delete only if the branch points to this commit hash.
            if_exists: If set to `True`, a missing branch is not an error.

        Raises:
            `bauplan.exceptions.BranchNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.MainBranchError`: if the branch is main.
            `bauplan.exceptions.ForbiddenError`: if the user can't delete the branch.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    @overload
    def delete_namespace(
        self,
        /,
        namespace: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_exists: Literal[False] = False,
    ) -> Commit: ...
    @overload
    def delete_namespace(
        self,
        /,
        namespace: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_exists: bool,
    ) -> Commit | None: ...
    def delete_namespace(
        self,
        /,
        namespace: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_exists: bool = False,
    ) -> Commit | None:
        """
        Delete an empty namespace from a branch.

        ```python
        import bauplan
        client = bauplan.Client()

        commit = client.delete_namespace('raw_data', 'username.feature', if_exists=True)
        ```

        Parameters:
            namespace: The name of the namespace.
            branch: The branch to delete the namespace from.
            commit_message: Optional, the commit message. Without it, the server writes one for the operation.
            expected_head: Optional, delete only if the branch points to this commit hash.
            if_exists: If set to `True`, a missing namespace is not an error.
        Returns:
            The `bauplan.schema.Commit` that deletes the namespace, or `None` when it does not exist and `if_exists` is set.

        Raises:
            `bauplan.exceptions.NamespaceNotFoundError`: if the namespace does not exist.
            `bauplan.exceptions.NamespaceNotEmptyError`: if the namespace still has tables.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.ForbiddenError`: if the user can't delete the namespace.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    @overload
    def delete_table(
        self,
        /,
        table: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_exists: Literal[False] = False,
    ) -> Commit: ...
    @overload
    def delete_table(
        self,
        /,
        table: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_exists: bool,
    ) -> Commit | None: ...
    def delete_table(
        self,
        /,
        table: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
        if_exists: bool = False,
    ) -> Commit | None:
        """
        Delete a table from a branch. The data files stay in the storage.

        ```python
        import bauplan
        client = bauplan.Client()

        commit = client.delete_table('raw_data.orders', 'username.feature', if_exists=True)
        ```

        Parameters:
            table: The full name of the table, `namespace.table`.
            branch: The branch to delete the table from.
            commit_message: Optional, the commit message. Without it, the server writes one for the operation.
            expected_head: Optional, delete only if the branch points to this commit hash.
            if_exists: If set to `True`, a missing table is not an error.
        Returns:
            The `bauplan.schema.Commit` that deletes the table, or `None` when it does not exist and `if_exists` is set.

        Raises:
            `bauplan.exceptions.TableNotFoundError`: if the table does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.ForbiddenError`: if the user can't delete the table.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def delete_tag(self, /, tag: str, *, if_exists: bool = False) -> None:
        """
        Delete a tag.

        ```python
        import bauplan
        client = bauplan.Client()

        client.delete_tag('v1.0', if_exists=True)
        ```

        Parameters:
            tag: The name of the tag.
            if_exists: If set to `True`, a missing tag is not an error.

        Raises:
            `bauplan.exceptions.TagNotFoundError`: if the tag does not exist.
            `bauplan.exceptions.TagChangedError`: if the tag changed during the delete.
            `bauplan.exceptions.ForbiddenError`: if the user can't delete the tag.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def diff_refs(
        self,
        /,
        from_ref: str,
        to_ref: str,
        *,
        namespace: str | None = None,
        limit: int | None = None,
    ) -> IteratorBetweenCommits[DiffEntry]:
        """
        List the tables and namespaces that differ between two refs, in name
        order.

        ```python
        import bauplan
        client = bauplan.Client()

        for entry in client.diff_refs('main', 'username.feature', namespace='^raw$'):
            print(entry.change, entry.entity)
        ```

        Parameters:
            from_ref: The ref to compare from, a branch, a tag or a commit hash.
            to_ref: The ref to compare to, a branch, a tag or a commit hash.
            namespace: Optional, filter changes by namespace. For renames, either namespace can match. Use `^` and `$` to anchor it to the start or the end.
            limit: Optional, max number of entries to get.
        Returns:
            A `bauplan.schema.IteratorBetweenCommits` over `bauplan.schema.DiffEntry` objects. Its `from_commit_hash` and `to_commit_hash` are the hashes of the commits the refs point to, and all the pages are read at those commits.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if a ref does not exist.
            `bauplan.exceptions.BadRequestError`: if the namespace filter is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def download_job_snapshot(self, /, job_id: str) -> zipfile.ZipFile:
        """
        Download a run's code snapshot as an in-memory ZIP archive.

        ```python
        #! my_job: bauplan.schema.Job = ...  # ty: ignore[invalid-assignment]
        import bauplan
        client = bauplan.Client()

        with client.download_job_snapshot(my_job.id) as snapshot:
            print(snapshot.namelist())
        ```

        Parameters:
            job_id: The ID of the run.
        Returns:
            A `zipfile.ZipFile` opened for reading.

        Raises:
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist or is not a run.
            `bauplan.exceptions.SnapshotNotFoundError`: if the job has no snapshot.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot read the snapshot.
            `bauplan.exceptions.BauplanStatusError`: if storage returns an HTTP error.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the download fails.
            `zipfile.BadZipFile`: if the snapshot is not a valid ZIP archive.
        """
    def download_task_logs(self, /, job_id: str, task_id: str) -> TaskLogContents:
        """
        Download a task's stdout and stderr as text.

        This loads both streams into memory. For large logs, use `Client.get_task_logs`
        and read the files in chunks from the presigned URLs.

        ```python
        #! my_job: bauplan.schema.JobWithTasks = ...  # ty: ignore[invalid-assignment]
        import bauplan
        client = bauplan.Client()

        if my_job.failed_task_id is not None:
            logs = client.download_task_logs(my_job.id, my_job.failed_task_id)
            print(logs.stderr)
        ```

        Parameters:
            job_id: The ID of the job.
            task_id: The ID of a task in the job.
        Returns:
            A `bauplan.schema.TaskLogContents` object with `stdout` and `stderr` as UTF-8 strings.
            Invalid UTF-8 sequences are replaced with the Unicode replacement character.

        Raises:
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
            `bauplan.exceptions.TaskNotFoundError`: if the task does not exist in the job.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot read the logs.
            `bauplan.exceptions.BauplanStatusError`: if storage returns an HTTP error.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when a download fails.
        """
    def get_branch(self, /, branch: str) -> Branch:
        """
        Get a branch.

        ```python
        import bauplan
        client = bauplan.Client()

        branch = client.get_branch('main')
        ```

        Parameters:
            branch: The name of the branch.
        Returns:
            A `bauplan.schema.Branch` object.

        Raises:
            `bauplan.exceptions.BranchNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_caller_identity(self, /) -> CallerIdentity:
        """
        Get the identity the client acts as.

        ```python
        import bauplan
        client = bauplan.Client()

        identity = client.get_caller_identity()
        print(identity.username)
        ```

        Returns:
            A `bauplan.schema.CallerIdentity` object.

        Raises:
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_job(self, /, job_id: str) -> JobWithTasks:
        """
        Get a job and its tasks by job ID.

        ```python
        #! my_job: bauplan.schema.Job = ...  # ty: ignore[invalid-assignment]
        import bauplan
        client = bauplan.Client()

        job = client.get_job(my_job.id)
        print(job.status)

        if job.failure is not None:
            print(job.failure)
        ```

        Parameters:
            job_id: The ID of the job.
        Returns:
            A `bauplan.schema.JobWithTasks` object.

        Raises:
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
            `bauplan.exceptions.ForbiddenError`: if the user cannot read the job.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_job_snapshot(self, /, job_id: str) -> PresignedUrl:
        """
        Get a presigned URL for a run's code snapshot.

        In most cases, use `Client.download_job_snapshot` to open the snapshot directly.

        ```python
        #! my_job: bauplan.schema.Job = ...  # ty: ignore[invalid-assignment]
        import bauplan
        client = bauplan.Client()

        snapshot = client.get_job_snapshot(my_job.id)
        print(snapshot.expires_at)
        ```

        Parameters:
            job_id: The ID of the run.
        Returns:
            A `bauplan.schema.PresignedUrl` with the URL and its expiration time.

        Raises:
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist or is not a run.
            `bauplan.exceptions.SnapshotNotFoundError`: if the job has no snapshot.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot read the snapshot.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_namespace(self, /, namespace: str, ref: str) -> NamespaceAtCommit:
        """
        Get a namespace at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        namespace = client.get_namespace('raw_data', 'main')
        ```

        Parameters:
            namespace: The name of the namespace.
            ref: The ref, a branch, a tag or a commit hash.
        Returns:
            A `bauplan.schema.NamespaceAtCommit` with the hash of the commit `ref` points to.

        Raises:
            `bauplan.exceptions.NamespaceNotFoundError`: if the namespace does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_table(self, /, table: str, ref: str) -> TableAtCommit:
        """
        Get a table at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        table = client.get_table('bauplan.titanic', 'main')
        print(table.records, table.schema.names)
        ```

        Parameters:
            table: The full name of the table, `namespace.table`.
            ref: The ref, a branch, a tag or a commit hash.
        Returns:
            A `bauplan.schema.TableAtCommit` with the hash of the commit `ref` points to.

        Raises:
            `bauplan.exceptions.TableNotFoundError`: if the table does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_tag(self, /, tag: str) -> Tag:
        """
        Get a tag.

        ```python
        import bauplan
        client = bauplan.Client()

        tag = client.get_tag('v1.0')
        ```

        Parameters:
            tag: The name of the tag.
        Returns:
            A `bauplan.schema.Tag` object.

        Raises:
            `bauplan.exceptions.TagNotFoundError`: if the tag does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def get_task_logs(self, /, job_id: str, task_id: str) -> TaskLogs:
        """
        Get presigned URLs for a task's stdout and stderr.

        In most cases, use `Client.download_task_logs` to read the logs directly.

        ```python
        #! my_job: bauplan.schema.Job = ...  # ty: ignore[invalid-assignment]
        #! my_task: bauplan.schema.Task = ...  # ty: ignore[invalid-assignment]
        import bauplan
        client = bauplan.Client()

        logs = client.get_task_logs(my_job.id, my_task.id)
        print(logs.stdout.expires_at)
        ```

        Parameters:
            job_id: The ID of the job.
            task_id: The ID of a task in the job.
        Returns:
            A `bauplan.schema.TaskLogs` object with a `bauplan.schema.PresignedUrl` for each stream.

        Raises:
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
            `bauplan.exceptions.TaskNotFoundError`: if the task does not exist in the job.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot read the logs.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def has_branch(self, /, branch: str) -> bool:
        """
        Check if a branch exists.

        ```python
        import bauplan
        client = bauplan.Client()

        if client.has_branch('main'):
            ...
        ```

        Parameters:
            branch: The name of the branch.
        Returns:
            A boolean for if the branch exists.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def has_namespace(self, /, namespace: str, ref: str) -> bool:
        """
        Check if a namespace exists at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        if client.has_namespace('raw_data', 'main'):
            ...
        ```

        Parameters:
            namespace: The name of the namespace.
            ref: The ref, a branch, a tag or a commit hash.
        Returns:
            A boolean for if the namespace exists.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def has_table(self, /, table: str, ref: str) -> bool:
        """
        Check if a table exists at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        if client.has_table('bauplan.titanic', 'main'):
            ...
        ```

        Parameters:
            table: The full name of the table, `namespace.table`.
            ref: The ref, a branch, a tag or a commit hash.
        Returns:
            A boolean for if the table exists.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def has_tag(self, /, tag: str) -> bool:
        """
        Check if a tag exists.

        ```python
        import bauplan
        client = bauplan.Client()

        if client.has_tag('v1.0'):
            ...
        ```

        Parameters:
            tag: The name of the tag.
        Returns:
            A boolean for if the tag exists.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def import_data(
        self,
        /,
        table: str,
        search_uri: str,
        *,
        branch: str | None = None,
        namespace: str | None = None,
        continue_on_error: bool = False,
        import_duplicate_files: bool = False,
        best_effort: bool = False,
        preview: str | None = None,
        args: dict[str, str] | None = None,
        priority: int | None = None,
        client_timeout: int | None = None,
        detach: bool = False,
    ) -> TableDataImportState:
        """
        Imports data into an already existing table.

        ```python
        import bauplan
        client = bauplan.Client()

        state = client.import_data(
            table='my_table_name',
            search_uri='s3://path/to/my/files/*.parquet',
            branch='my_branch_name',
        )
        if state.error:
            print(f"Import failed: {state.error}")
        else:
            print(f"Import succeeded: {state.job_status}")
        ```

        Parameters:
            table: Previously created table into which data will be imported.
            search_uri: URI to scan for files to import.
            branch: Branch in which to import the table.
            namespace: Namespace of the table. If not specified, namespace will be inferred from table name or default settings.
            continue_on_error: Do not fail the import even if 1 data import fails.
            import_duplicate_files: Ignore prevention of importing files that were already imported.
            best_effort: Ignore source columns that are not in the table schema instead of failing the import.
            preview: Whether to enable or disable preview mode for the import.
            args: dict of arbitrary args to pass to the backend.
            priority: Optional job priority (1-10, where 10 is highest priority).
            client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 1800 seconds.
            detach: Whether to detach the job and return immediately without waiting for the job to finish.
        Returns:
            A `bauplan.state.TableDataImportState` object.
        """
    def list_branches(
        self,
        /,
        *,
        name: str | None = None,
        owned: bool = False,
        limit: int | None = None,
    ) -> typing.Iterator[Branch]:
        """
        List the branches in the Bauplan catalog.

        ```python
        import bauplan
        client = bauplan.Client()

        for branch in client.list_branches(name='^username.', owned=True):
            ...
        ```

        Parameters:
            name: Optional, filter the branches by name. Use `^` and `$` to anchor it to the start or the end.
            owned: If set to `True`, only the branches of the caller.
            limit: Optional, max number of branches to get.
        Returns:
            An iterator over `bauplan.schema.Branch` objects.

        Raises:
            `bauplan.exceptions.BadRequestError`: if the name filter is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def list_commits(
        self, /, ref: str, *, limit: int | None = None
    ) -> IteratorAtCommit[Commit]:
        """
        List the commit history at a ref, newest first.

        ```python
        import bauplan
        client = bauplan.Client()

        for commit in client.list_commits('main', limit=50):
            ...
        ```

        Parameters:
            ref: The ref, a branch, a tag or a commit hash.
            limit: Optional, max number of commits to get.
        Returns:
            A `bauplan.schema.IteratorAtCommit` over `bauplan.schema.Commit` objects. Its `commit_hash` is the hash of the commit `ref` points to, and all the pages are read at that commit.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def list_jobs(
        self, /, *, owned: bool = False, limit: int | None = None
    ) -> typing.Iterator[Job]:
        """
        List jobs, newest first.

        ```python
        import bauplan
        client = bauplan.Client()

        for job in client.list_jobs(limit=10):
            print(job.id, job.kind, job.status)
        ```

        Parameters:
            owned: If set to `True`, only the jobs of the caller.
            limit: Optional, max number of jobs to get.
        Returns:
            An iterator over `bauplan.schema.Job` objects.

        Raises:
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def list_namespaces(
        self, /, ref: str, *, name: str | None = None, limit: int | None = None
    ) -> IteratorAtCommit[NamespaceIdentifier]:
        """
        List the namespaces at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        for namespace in client.list_namespaces('main', name='^raw_'):
            ...
        ```

        Parameters:
            ref: The ref, a branch, a tag or a commit hash.
            name: Optional, filter the namespaces by name. Use `^` and `$` to anchor it to the start or the end.
            limit: Optional, max number of namespaces to get.
        Returns:
            A `bauplan.schema.IteratorAtCommit` over `bauplan.schema.NamespaceIdentifier` objects. Its `commit_hash` is the hash of the commit `ref` points to, and all the pages are read at that commit.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.BadRequestError`: if the name filter is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def list_tables(
        self,
        /,
        ref: str,
        *,
        name: str | None = None,
        namespace: str | None = None,
        limit: int | None = None,
    ) -> IteratorAtCommit[TableIdentifier]:
        """
        List the tables at a ref.

        ```python
        import bauplan
        client = bauplan.Client()

        for table in client.list_tables('main', namespace='bauplan'):
            ...
        ```

        Parameters:
            ref: The ref, a branch, a tag or a commit hash.
            name: Optional, filter the tables by their full name, `namespace.table`. Use `^` and `$` to anchor it to the start or the end.
            namespace: Optional, filter the tables by namespace, together with `name`. Use `^` and `$` to anchor it to the start or the end.
            limit: Optional, max number of tables to get.
        Returns:
            A `bauplan.schema.IteratorAtCommit` over `bauplan.schema.TableIdentifier` objects. Its `commit_hash` is the hash of the commit `ref` points to, and all the pages are read at that commit.

        Raises:
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.BadRequestError`: if a filter is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def list_tags(
        self, /, *, name: str | None = None, limit: int | None = None
    ) -> typing.Iterator[Tag]:
        """
        List the tags in the Bauplan catalog.

        ```python
        import bauplan
        client = bauplan.Client()

        for tag in client.list_tags(name='^v1.'):
            ...
        ```

        Parameters:
            name: Optional, filter the tags by name. Use `^` and `$` to anchor it to the start or the end.
            limit: Optional, max number of tags to get.
        Returns:
            An iterator over `bauplan.schema.Tag` objects.

        Raises:
            `bauplan.exceptions.BadRequestError`: if the name filter is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def merge_branch(
        self,
        /,
        from_ref: str,
        into_branch: str,
        *,
        strategy: MergeStrategy | None = None,
        expected_head: str | None = None,
    ) -> Commit | None:
        """
        Merge a ref into a branch.

        ```python
        import bauplan
        client = bauplan.Client()

        commit = client.merge_branch('username.feature', 'main')
        ```

        To set the message of the squash commit:

        ```python
        import bauplan
        client = bauplan.Client()

        commit = client.merge_branch(
            'username.feature',
            'main',
            strategy=bauplan.MergeStrategy.Squash(message='Merge the feature'),
        )
        ```

        Parameters:
            from_ref: The ref to merge, a branch, a tag or a commit hash.
            into_branch: The branch to merge into.
            strategy: Optional, how to merge, a `bauplan.schema.MergeStrategy`. It is `MergeStrategy.Squash()` by default.
            expected_head: Optional, merge only if the branch points to this commit hash.
        Returns:
            The `bauplan.schema.Commit` of the merge, or `None` when there is nothing to merge.

        Raises:
            `bauplan.exceptions.BranchNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.FromRefNotFoundError`: if the ref to merge does not exist.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.MergeConflictError`: if the merge has conflicts.
            `bauplan.exceptions.ForbiddenError`: if the user can't merge into the branch.
            `bauplan.exceptions.BadRequestError`: if `from_ref` is not a valid ref.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def plan_table_creation(
        self,
        /,
        table: str,
        search_uri: str,
        *,
        branch: str | None = None,
        namespace: str | None = None,
        partitioned_by: str | None = None,
        replace: bool | None = None,
        args: dict[str, str] | None = None,
        priority: int | None = None,
        client_timeout: int | None = None,
    ) -> TableCreatePlanState:
        """
        Create a table import plan from an object storage location.

        This operation will attempt to create a table based on schemas of N
        parquet files found by a given search uri. A YAML file containing the
        schema and plan is returned and if there are no conflicts, it is
        automatically applied.

        ```python
        import bauplan
        client = bauplan.Client()

        plan_state = client.plan_table_creation(
            table='my_table_name',
            search_uri='s3://path/to/my/files/*.parquet',
            branch='my_branch_name',
        )
        if plan_state.error:
            print(f"Plan failed: {plan_state.error}")
        else:
            print(plan_state.plan)
        ```

        To manually add partitioning to a plan before applying it:

        ```python
        import yaml
        import bauplan

        client = bauplan.Client()

        plan_state = client.plan_table_creation(
            table='my_partitioned_table',
            search_uri='s3://your-data/*.parquet',
            branch='my_branch',
        )

        # Modify plan to add partitioning
        plan = yaml.safe_load(plan_state.plan)
        plan['schema_info']['partitions'] = [
            {
                'from_column_name': 'datetime_column',
                'transform': {'name': 'year'},
            }
        ]

        # Apply the modified plan
        client.apply_table_creation_plan(yaml.dump(plan))
        ```

        Parameters:
            table: The table which will be created.
            search_uri: The location of the files to scan for schema.
            branch: The branch name in which to create the table.
            namespace: Optional argument specifying the namespace. If not specified, it will be inferred based on table location or the default.
            partitioned_by: Optional argument specifying the table partitioning.
            replace: Replace the table if it already exists.
            args: dict of arbitrary args to pass to the backend.
            priority: Optional job priority (1-10, where 10 is highest priority).
            client_timeout: seconds to timeout; this also cancels the remote job execution. Defaults to 1800 seconds.

        Returns:
            A `bauplan.state.TableCreatePlanState` object.

        Raises:
            `bauplan.exceptions.TableCreatePlanStatusError`: if the table creation plan fails.
        """
    def query(
        self,
        /,
        query: str,
        ref: str,
        *,
        namespace: str | None = None,
        cache: bool = True,
        max_rows: int | None = None,
        priority: int = 7,
        timeout_seconds: int | None = 600,
    ) -> QueryResult:
        """
        Execute a SQL query and return its job and an Arrow stream.

        ```python
        import bauplan

        client = bauplan.Client()
        result = client.query("SELECT avg(Age) AS average_age FROM bauplan.titanic", ref="main")
        print(result.job.id)
        table = result.to_arrow().read_all()
        ```

        Parameters:
            query: The SQL query to execute. Column and table names are case-sensitive.
            ref: The ref, a branch, a tag or a commit hash.
            namespace: The namespace for unqualified table names. Defaults to `bauplan`.
            cache: Whether to use cached query results.
            max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
            priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
            timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
        Returns:
            A `bauplan.QueryResult`. The stream can be consumed once.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.PlanningFailedError`: if planning fails.
            `bauplan.exceptions.JobFailedError`: if the query fails during execution.
            `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
            `bauplan.exceptions.QueryResultError`: if the query completed but we can't open the result stream.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
            `ValueError`: if `max_rows` is zero.
        """
    def query_to_csv_file(
        self,
        /,
        query: str,
        ref: str,
        *,
        path: str | pathlib.Path,
        namespace: str | None = None,
        cache: bool = True,
        max_rows: int | None = None,
        priority: int = 7,
        timeout_seconds: int | None = 600,
    ) -> pathlib.Path:
        """
        Export the results of a SQL query to a file in CSV format.

        ```python
        import bauplan
        client = bauplan.Client()

        client.query_to_csv_file(
            query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
            ref='my_ref_or_branch_name',
            path='/tmp/out.csv',
        )
        ```

        Parameters:
            query: The SQL query to execute. Column and table names are case-sensitive.
            ref: The ref, a branch, a tag or a commit hash.
            path: The path of the CSV file to write.
            namespace: The namespace for unqualified table names. Defaults to `bauplan`.
            cache: Whether to use cached query results.
            max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
            priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
            timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
        Returns:
            The path of the file written.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.PlanningFailedError`: if planning fails.
            `bauplan.exceptions.JobFailedError`: if the query fails during execution.
            `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
            `bauplan.exceptions.QueryResultError`: if the query completed but we can't read or export its results.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
            `ValueError`: if `max_rows` is zero.
        """
    def query_to_generator(
        self,
        /,
        query: str,
        ref: str,
        *,
        namespace: str | None = None,
        cache: bool = True,
        max_rows: int | None = None,
        priority: int = 7,
        timeout_seconds: int | None = 600,
    ) -> typing.Iterator[dict[str, typing.Any]]:
        """
        Execute a SQL query and return the results as a generator, where each row is
        a Python dictionary.

        ```python
        import bauplan
        client = bauplan.Client()

        # query the table and iterate through the results one row at a time
        res = client.query_to_generator(
            query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
            ref='my_ref_or_branch_name',
        )

        for row in res:
            ... # handle results
        ```

        Parameters:
            query: The SQL query to execute. Column and table names are case-sensitive.
            ref: The ref, a branch, a tag or a commit hash.
            namespace: The namespace for unqualified table names. Defaults to `bauplan`.
            cache: Whether to use cached query results.
            max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
            priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
            timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.

        Yields:
            A dictionary representing a row of query results.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.PlanningFailedError`: if planning fails.
            `bauplan.exceptions.JobFailedError`: if the query fails during execution.
            `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
            `bauplan.exceptions.QueryResultError`: if the query completed but its results cannot be read.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
            `ValueError`: if `max_rows` is zero.
        """
    def query_to_json_file(
        self,
        /,
        query: str,
        ref: str,
        *,
        path: str | pathlib.Path,
        file_format: Literal["json", "jsonl"] = "json",
        namespace: str | None = None,
        cache: bool = True,
        max_rows: int | None = None,
        priority: int = 7,
        timeout_seconds: int | None = 600,
    ) -> pathlib.Path:
        """
        Export the results of a SQL query to a file in JSON format.

        ```python
        import bauplan
        client = bauplan.Client()

        client.query_to_json_file(
            query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
            ref='my_ref_or_branch_name',
            path='/tmp/out.json',
        )
        ```

        Parameters:
            query: The SQL query to execute. Column and table names are case-sensitive.
            ref: The ref, a branch, a tag or a commit hash.
            path: The path of the JSON file to write.
            file_format: The output format, either `"json"` or `"jsonl"`.
            namespace: The namespace for unqualified table names. Defaults to `bauplan`.
            cache: Whether to use cached query results.
            max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
            priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
            timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
        Returns:
            The path of the file written.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.PlanningFailedError`: if planning fails.
            `bauplan.exceptions.JobFailedError`: if the query fails during execution.
            `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
            `bauplan.exceptions.QueryResultError`: if the query completed but we can't read or export its results.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
            `ValueError`: if `max_rows` is zero.
        """
    def query_to_parquet_file(
        self,
        /,
        query: str,
        ref: str,
        *,
        path: str | pathlib.Path,
        namespace: str | None = None,
        cache: bool = True,
        max_rows: int | None = None,
        priority: int = 7,
        timeout_seconds: int | None = 600,
    ) -> pathlib.Path:
        """
        Export the results of a SQL query to a file in Parquet format.

        ```python
        import bauplan
        client = bauplan.Client()

        client.query_to_parquet_file(
            query='SELECT Name, Age FROM bauplan.titanic LIMIT 100',
            ref='my_ref_or_branch_name',
            path='/tmp/out.parquet',
        )
        ```

        Parameters:
            query: The SQL query to execute. Column and table names are case-sensitive.
            ref: The ref, a branch, a tag or a commit hash.
            path: The path of the Parquet file to write.
            namespace: The namespace for unqualified table names. Defaults to `bauplan`.
            cache: Whether to use cached query results.
            max_rows: The maximum number of rows to return, either a positive integer or `None` for no limit.
            priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `7`.
            timeout_seconds: How long the query may take, in seconds. Defaults to `600`. Set to `None` for no deadline.
        Returns:
            The path of the file written.

        Raises:
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the ref does not exist.
            `bauplan.exceptions.PlanningFailedError`: if planning fails.
            `bauplan.exceptions.JobFailedError`: if the query fails during execution.
            `bauplan.exceptions.JobCancelledError`: if the query is cancelled.
            `bauplan.exceptions.QueryResultError`: if the query completed but we can't read or export its results.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot execute the query.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
            `ValueError`: if `max_rows` is zero.
        """
    def rename_branch(self, /, branch: str, new_branch: str) -> Branch:
        """
        Rename a branch. The new name should start with the username,
        `username.branch_name`, otherwise non-admin users can't rename it.

        ```python
        import bauplan
        client = bauplan.Client()

        branch = client.rename_branch('username.old_name', 'username.new_name')
        ```

        Parameters:
            branch: The name of the branch.
            new_branch: The new name of the branch.
        Returns:
            The renamed `bauplan.schema.Branch`.

        Raises:
            `bauplan.exceptions.BranchNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.BranchNameConflictError`: if a branch with the new name exists.
            `bauplan.exceptions.TagNameConflictError`: if a tag with the new name exists.
            `bauplan.exceptions.MainBranchError`: if the branch is main.
            `bauplan.exceptions.ForbiddenError`: if the user can't rename the branch.
            `bauplan.exceptions.BadRequestError`: if the new name is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def rename_table(
        self,
        /,
        table: str,
        new_table: str,
        branch: str,
        *,
        commit_message: str | None = None,
        expected_head: str | None = None,
    ) -> TableWithCommit:
        """
        Rename a table on a branch, or move it to another namespace.

        ```python
        import bauplan
        client = bauplan.Client()

        table = client.rename_table('raw_data.orders', 'raw_data.orders_v1', 'username.feature')
        ```

        Parameters:
            table: The full name of the table, `namespace.table`.
            new_table: The new full name of the table, `namespace.table`. The namespace must exist.
            branch: The branch to rename the table on.
            commit_message: Optional, the commit message. Without it, the server writes one for the operation.
            expected_head: Optional, rename only if the branch points to this commit hash.
        Returns:
            The renamed `bauplan.schema.TableWithCommit`. Its `commit` is the commit that renames it, or the head of the branch when the name does not change.

        Raises:
            `bauplan.exceptions.TableNotFoundError`: if the table does not exist.
            `bauplan.exceptions.NameConflictError`: if a namespace or a table with the new name exists.
            `bauplan.exceptions.NamespaceNotFoundError`: if the namespace of the new name does not exist.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head`.
            `bauplan.exceptions.ForbiddenError`: if the user can't rename the table.
            `bauplan.exceptions.BadRequestError`: if the new name is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def rename_tag(self, /, tag: str, new_tag: str) -> Tag:
        """
        Rename a tag.

        ```python
        import bauplan
        client = bauplan.Client()

        tag = client.rename_tag('v1.0', 'v1.0.0')
        ```

        Parameters:
            tag: The name of the tag.
            new_tag: The new name of the tag.
        Returns:
            The renamed `bauplan.schema.Tag`.

        Raises:
            `bauplan.exceptions.TagNotFoundError`: if the tag does not exist.
            `bauplan.exceptions.TagNameConflictError`: if a tag with the new name exists.
            `bauplan.exceptions.BranchNameConflictError`: if a branch with the new name exists.
            `bauplan.exceptions.TagChangedError`: if the tag changed during the rename.
            `bauplan.exceptions.ForbiddenError`: if the user can't rename the tag.
            `bauplan.exceptions.BadRequestError`: if the new name is not valid.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """
    def run(
        self,
        /,
        project_dir: str,
        ref: str,
        *,
        namespace: str | None = None,
        parameters: dict[str, str | int | float | bool] | None = None,
        cache: bool = True,
        dry_run: bool = False,
        skip_expectations: bool = False,
        preview: bool = False,
        detach: bool = True,
        logger: logging.Logger | None = None,
        commit_message: str | None = None,
        expected_head: str | None = None,
        priority: int = 5,
        timeout_seconds: int | None = 3600,
    ) -> JobWithTasks:
        """
        Run a Bauplan project and return the job and its tasks.

        With `detach=True` (the default), this returns as soon as the server accepts
        the run. Use `Client.wait_for_job` to wait without streaming logs.

        With `detach=False`, the client waits for the run and streams task output
        to `sys.stdout` and `sys.stderr`. If a stream is unavailable, the client
        still waits for the job. Ctrl-C asks the server to cancel the run.
        Both `JobFailedError` and `JobCancelledError` include the job in `exc.job`.

        ## Examples

        ```python
        #! client = bauplan.Client()
        job = client.run(
            project_dir="./etl_pipelines/daily_sales",
            ref="username.dev_branch",
            namespace="sales_analytics",
            detach=False,
        )
        print(job.status)
        ```

        Parameters:
            project_dir: The directory containing `bauplan_project.yml` or `bauplan_project.yaml`.
            ref: The branch to run the project on.
            namespace: The namespace to run the project in. Defaults to `bauplan`.
            parameters: Parameters for SQL and Python models.
            cache: Whether to reuse cached task outputs.
            dry_run: Whether to run the project without materializing models.
            skip_expectations: Whether to run the project without executing expectations.
            preview: Whether to include a preview of intermediate results in the task logs. Use `detach=False` to see it live.
            detach: Whether to return immediately after submission. Defaults to `True`.
            logger: With `detach=False`, send both stdout and stderr to `logger.info`
                instead of `sys.stdout` and `sys.stderr`. Each record includes
                `task_id` and `stream` (`stdout` or `stderr`).
            commit_message: Optional, the commit message. Without it, the server writes one for the operation.
            expected_head: Optional, require this commit hash at submission and when merging the run.
            priority: The job priority, from 1 to 10, where 10 is the highest. Defaults to `5`.
            timeout_seconds: How long the run may take, in seconds. Defaults to `3600`. Set to `None` for no deadline.
        Returns:
            A `bauplan.schema.JobWithTasks` object.

        Raises:
            `ValueError`: if `logger` is set with `detach=True`.
            `bauplan.exceptions.PlanningFailedError`: if planning fails.
            `bauplan.exceptions.JobFailedError`: if the run fails with `detach=False`.
            `bauplan.exceptions.JobCancelledError`: if the run is cancelled with `detach=False`.
            `bauplan.exceptions.RefNotFoundError`: if the branch does not exist.
            `bauplan.exceptions.NotABranchError`: if the ref is not a branch.
            `bauplan.exceptions.BranchHeadChangedError`: if the branch does not point to `expected_head` at submission.
            `bauplan.exceptions.BadRequestError`: if the request is invalid.
            `bauplan.exceptions.ForbiddenError`: if the user cannot run the project.
            `bauplan.exceptions.CatalogNotFoundError`: if the catalog does not exist.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of the Bauplan exceptions above, also raised when we can't read the project, create its snapshot or communicate with the server.
        """
    def wait_for_job(self, /, job_id: str) -> JobWithTasks:
        """
        Wait for a job to finish without streaming logs.

        If the job fails or is cancelled, the exception includes the job in `exc.job`.
        Interrupting the wait leaves the job running.

        ```python
        #! client = bauplan.Client()
        #! job_id = "e6b14740-5f6d-41eb-98b7-dc6ca5e23df8"
        job = client.wait_for_job(job_id)
        print(job.status)
        ```

        Parameters:
            job_id: The ID of the job.
        Returns:
            The completed `bauplan.schema.JobWithTasks`.

        Raises:
            `bauplan.exceptions.JobFailedError`: if the job failed.
            `bauplan.exceptions.JobCancelledError`: if the job was cancelled.
            `bauplan.exceptions.JobNotFoundError`: if the job does not exist.
            `bauplan.exceptions.ForbiddenError`: if the user cannot read the job.
            `bauplan.exceptions.UnauthorizedError`: if the user's credentials are invalid.
            `bauplan.exceptions.BauplanError`: the base of every error above, also raised when the request does not reach the server.
        """

@final
class QueryResult:
    """
    A query job and a single-use Arrow stream.

    Pass the result to an Arrow consumer or use `to_arrow()` with PyArrow.
    The job remains available after the stream closes.
    """
    def __arrow_c_schema__(self, /) -> typing.Any: ...
    def __arrow_c_stream__(
        self, /, requested_schema: typing.Any = None
    ) -> typing.Any: ...
    def __enter__(self, /) -> QueryResult: ...
    def __exit__(self, _exc_type: object, _exc: object, _tb: object, /) -> None: ...
    def close(self, /) -> None:
        """
        Release the stream unless an Arrow consumer has already taken it.
        """
    @property
    def job(self, /) -> JobWithTasks:
        """
        The completed query job.
        """
    def to_arrow(self, /) -> pyarrow.RecordBatchReader:
        """
        Transfer the stream to a `pyarrow.RecordBatchReader`. Close the reader when done.

        ```python
        #! result: bauplan.QueryResult = ...  # ty: ignore[invalid-assignment]
        with result.to_arrow() as reader:
            for batch in reader:
                print(batch.num_rows)
        ```
        """
