const redirects = [
  // Legacy guides redirects
  { from: "/guides/casting", to: "/how-to/import-and-lay-out-tables/control-types-at-import" },
  {
    from: "/guides/schema_conflicts",
    to: "/how-to/import-and-lay-out-tables/control-types-at-import",
  },
  {
    from: "/concepts/schema-conflicts",
    to: "/how-to/import-and-lay-out-tables/control-types-at-import",
  },
  {
    from: "/concepts/semantic_annotations",
    to: "/concepts/semantics",
  },
  { from: "/guides/detached_runs", to: "/reference/cli#bauplan-job" },
  { from: "/guides/import_data", to: "/how-to/ingest-from-a-source" },
  { from: "/guides/parameters", to: "/how-to/build-pipelines/parametrize-a-pipeline" },
  { from: "/guides/partitioning", to: "/concepts/tables#file-layout-and-partitioning" },
  {
    from: "/guides/secrets",
    to: "/how-to/build-pipelines/parametrize-a-pipeline",
  },

  // The parallel /agents tree and its older /llms URLs both collapse into the
  // single setup page. Each entry also produces the .md stub agents follow.
  { from: "/llms", to: "/learn/set-up-your-agent" },
  { from: "/llms/quick_start", to: "/learn/set-up-your-agent" },
  {
    from: "/llms/explore_data",
    to: "/learn/set-up-your-agent#available-skills",
  },
  {
    from: "/llms/mcp_server",
    to: "/learn/set-up-your-agent#mcp-server",
  },
  { from: "/agents", to: "/learn/set-up-your-agent" },
  { from: "/llms/tutorial", to: "/learn/set-up-your-agent#skills" },
  {
    from: "/llms/tutorial/create",
    to: "/learn/set-up-your-agent#skills",
  },
  {
    from: "/llms/tutorial/publish",
    to: "/learn/set-up-your-agent#skills",
  },
  { from: "/llms/tutorial/test", to: "/learn/set-up-your-agent#skills" },
  { from: "/agents/overview", to: "/learn/set-up-your-agent" },
  { from: "/agents/skills", to: "/learn/set-up-your-agent#skills" },
  { from: "/agents/mcp", to: "/learn/set-up-your-agent#mcp-server" },
  {
    from: "/agents/context",
    to: "/learn/set-up-your-agent#docs-and-repository-context",
  },

  // Legacy nested warehouse paths
  {
    from: "/integrations/warehouses_lakehouses/snowflake/snowflake_inbound",
    to: "/integrations/warehouses-lakehouses/snowflake-inbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/snowflake/snowflake_outbound",
    to: "/integrations/warehouses-lakehouses/snowflake-outbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/big_query/big_query_inbound",
    to: "/integrations/warehouses-lakehouses/big-query-inbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/big_query/big_query_outbound",
    to: "/integrations/warehouses-lakehouses/big-query-outbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/snowflake",
    to: "/integrations/warehouses-lakehouses/snowflake-inbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/big_query",
    to: "/integrations/warehouses-lakehouses/big-query-inbound",
  },

  // Tutorial pages moved to the Learn section
  { from: "/tutorial/installation", to: "/learn/install-bauplan" },
  { from: "/tutorial/connect-your-agent", to: "/learn/set-up-your-agent" },
  { from: "/tutorial/quick-start", to: "/learn/your-first-workflow" },
  { from: "/tutorial/data-branches", to: "/learn/your-first-workflow" },
  { from: "/tutorial/import", to: "/how-to/ingest-from-a-source" },
  { from: "/tutorial/s3-permissions", to: "/learn/install-bauplan" },
  // Sections replaced by the How-to guides
  { from: "/overview", to: "/concepts/architecture" },
  { from: "/overview/execution-model", to: "/concepts/pipelines#execution-model" },
  { from: "/overview/architecture", to: "/concepts/architecture" },
  { from: "/overview/deployment", to: "/concepts/architecture" },
  { from: "/common-scenarios", to: "/learn/your-first-workflow" },
  { from: "/common-scenarios/sdk-or-cli", to: "/learn/install-bauplan" },
  { from: "/common-scenarios/detached-runs", to: "/reference/cli#bauplan-job" },
  { from: "/common-scenarios/parameterized-runs", to: "/how-to/build-pipelines/parametrize-a-pipeline" },
  { from: "/common-scenarios/conflict-management", to: "/how-to/publish/handle-merge-conflicts" },
  { from: "/common-scenarios/branching-workflows", to: "/how-to/publish/write-audit-publish" },
  { from: "/common-scenarios/multi-stage-pipelines", to: "/how-to/build-pipelines/structure-a-pipeline" },
  { from: "/common-scenarios/schema-conflicts", to: "/how-to/import-and-lay-out-tables/control-types-at-import" },
  { from: "/common-scenarios/partitioning", to: "/how-to/import-and-lay-out-tables/partition-tables-at-import-time" },
  { from: "/common-scenarios/sql-files", to: "/how-to/organize-code/organize-sql-files" },
  { from: "/concepts/projects", to: "/how-to/build-pipelines/set-up-a-project" },
  { from: "/concepts/models", to: "/how-to/build-pipelines/write-a-pipeline" },
  { from: "/concepts/expectations", to: "/how-to/build-pipelines/add-expectations-to-a-pipeline" },

  // Legacy tutorial paths
  { from: "/tutorial/03_pipelines", to: "/concepts/pipelines" },
  { from: "/tutorial/04_import", to: "/how-to/ingest-from-a-source" },
  { from: "/tutorial/pipelines", to: "/concepts/pipelines" },

  // Legacy git_for_data paths
  { from: "/concepts/git_for_data/walkthrough", to: "/concepts/catalog-and-branches" },

  { from: "/concepts/namespaces", to: "/concepts/tables#namespaces" },

  // Git for Data pages replaced by the Catalog and branches page
  { from: "/concepts/git-for-data", to: "/concepts/catalog-and-branches" },
  {
    from: "/concepts/git-for-data/tags",
    to: "/concepts/catalog-and-branches#commits-tags-and-time-travel",
  },
  {
    from: "/concepts/git-for-data/transactional-pipelines",
    to: "/concepts/catalog-and-branches#transactional-branches",
  },
  {
    from: "/concepts/git-for-data/commits-refs",
    to: "/concepts/catalog-and-branches#commits-tags-and-time-travel",
  },
  {
    from: "/concepts/git-for-data/data-branches",
    to: "/concepts/catalog-and-branches#data-branches",
  },

  // Semantic annotations page replaced by the Semantic layer page
  { from: "/concepts/semantic-annotations", to: "/concepts/semantics" },

  // Underscore-to-dash redirects (old URLs -> new URLs)
  { from: "/tutorial/quick_start", to: "/learn/your-first-workflow" },
  { from: "/tutorial/data_branches", to: "/learn/your-first-workflow" },
  { from: "/tutorial/s3_permissions", to: "/learn/install-bauplan" },
  { from: "/overview/execution_model", to: "/concepts/pipelines#execution-model" },
  {
    from: "/concepts/schema_conflicts",
    to: "/how-to/import-and-lay-out-tables/control-types-at-import",
  },
  { from: "/concepts/git_for_data", to: "/concepts/catalog-and-branches" },
  {
    from: "/concepts/git_for_data/transactional_pipelines",
    to: "/concepts/catalog-and-branches#transactional-branches",
  },
  {
    from: "/concepts/git_for_data/commits_refs",
    to: "/concepts/catalog-and-branches#commits-tags-and-time-travel",
  },
  {
    from: "/concepts/git_for_data/data_branches",
    to: "/concepts/catalog-and-branches#data-branches",
  },
  {
    from: "/concepts/git_for_data/tags",
    to: "/concepts/catalog-and-branches#commits-tags-and-time-travel",
  },
  {
    from: "/integrations/warehouses_lakehouses",
    to: "/integrations/warehouses-lakehouses",
  },
  {
    from: "/integrations/warehouses_lakehouses/snowflake_inbound",
    to: "/integrations/warehouses-lakehouses/snowflake-inbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/snowflake_outbound",
    to: "/integrations/warehouses-lakehouses/snowflake-outbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/big_query_inbound",
    to: "/integrations/warehouses-lakehouses/big-query-inbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/big_query_outbound",
    to: "/integrations/warehouses-lakehouses/big-query-outbound",
  },
  {
    from: "/integrations/warehouses_lakehouses/gcs",
    to: "/integrations/warehouses-lakehouses",
  },
  {
    from: "/integrations/warehouses-lakehouses/gcs",
    to: "/integrations/warehouses-lakehouses",
  },
  {
    from: "/integrations/notebooks_data_apps",
    to: "/integrations/notebooks-data-apps",
  },
  {
    from: "/integrations/notebooks_data_apps/jupyter_notebooks",
    to: "/integrations/notebooks-data-apps/jupyter-notebooks",
  },
  {
    from: "/integrations/notebooks_data_apps/marimo",
    to: "/integrations/notebooks-data-apps/marimo",
  },
  {
    from: "/integrations/notebooks_data_apps/streamlit",
    to: "/integrations/notebooks-data-apps/streamlit",
  },
  {
    from: "/integrations/bi_tools_postgres",
    to: "/integrations/bi-tools",
  },
  {
    from: "/integrations/bi-tools-postgres",
    to: "/integrations/bi-tools",
  },
  {
    from: "/integrations/bi_tools_postgres/metabase",
    to: "/integrations/bi-tools/metabase",
  },
  {
    from: "/integrations/bi-tools-postgres/metabase",
    to: "/integrations/bi-tools/metabase",
  },
  {
    from: "/integrations/data_int_and_etl",
    to: "/integrations/data-int-and-etl",
  },
  {
    from: "/integrations/data_int_and_etl/fivetran",
    to: "/integrations/data-int-and-etl/fivetran",
  },
  {
    from: "/integrations/data_int_and_etl/estuary",
    to: "/integrations/data-int-and-etl/estuary",
  },
  {
    from: "/reference/bauplan_exceptions",
    to: "/reference/bauplan-exceptions",
  },
  { from: "/reference/bauplan_schema", to: "/reference/bauplan-schema" },
  {
    from: "/reference/bauplan_standard_expectations",
    to: "/reference/bauplan-standard-expectations",
  },
  { from: "/reference/bauplan_state", to: "/reference/bauplan-state" },

  // Read the Docs URLs. The ones ending in .html are static pages in
  // static/en/latest, because this plugin writes /foo.html/index.html, which
  // CloudFront doesn't serve at /foo.html.
  { from: "/en/latest", to: "/" },
  { from: "/en/latest/concepts/git_for_data", to: "/concepts/catalog-and-branches" },
  { from: "/en/latest/overview", to: "/concepts/architecture" },
];

export default redirects;
