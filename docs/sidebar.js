import sdkPages from "./pages/reference/_sidebar.json";

export default {
  documentationSidebar: [
    "what-bauplan-is-not",
    {
      type: "category",
      label: "Learn Bauplan",
      collapsed: false,
      items: [
        "learn/install-bauplan",
        "learn/set-up-your-agent",
        "learn/your-first-workflow",
      ],
    },
    {
      type: "category",
      label: "Core Concepts",
      collapsed: false,
      items: [
        "concepts/catalog-and-branches",
        "concepts/tables",
        "concepts/semantics",
        "concepts/pipelines",
        "concepts/architecture",
      ],
    },
    {
      type: "category",
      label: "How-to guides",
      collapsed: false,
      items: [
        {
          type: "category",
          label: "Organize code",
          items: [
            "how-to/organize-code/how-to-structure-a-bauplan-repository",
            "how-to/organize-code/how-to-structure-a-bauplan-project",
            "how-to/organize-code/how-to-share-code-across-projects",
            "how-to/organize-code/how-to-organize-sql-files",
          ],
        },
        {
          type: "category",
          label: "Ingest from a source",
          items: [
            {
              type: "doc",
              id: "how-to/ingest-from-a-source/index",
              label: "Overview",
            },
            "how-to/ingest-from-a-source/how-to-ingest-cdc-files",
            "how-to/ingest-from-a-source/how-to-stream-cdc-into-bauplan",
            "how-to/ingest-from-a-source/how-to-ingest-scheduled-database-dumps",
            "how-to/ingest-from-a-source/how-to-ingest-from-an-api",
            "how-to/ingest-from-a-source/how-to-register-existing-iceberg-tables",
          ],
        },
        {
          type: "category",
          label: "Import and lay out tables",
          items: [
            "how-to/import-and-lay-out-tables/how-to-organize-the-lakehouse",
            "how-to/import-and-lay-out-tables/how-to-lay-out-data-on-object-storage",
            "how-to/import-and-lay-out-tables/how-to-choose-between-managed-and-external-tables",
            "how-to/import-and-lay-out-tables/how-to-partition-tables-at-import-time",
            "how-to/import-and-lay-out-tables/how-to-control-types-at-import",
            "how-to/import-and-lay-out-tables/how-to-transform-data-at-import-time",
          ],
        },
        {
          type: "category",
          label: "Build pipelines",
          items: [
            "how-to/build-pipelines/how-to-set-up-a-project",
            "how-to/build-pipelines/how-to-write-a-pipeline",
            "how-to/build-pipelines/how-to-add-expectations-to-a-pipeline",
            "how-to/build-pipelines/how-to-parametrize-a-pipeline",
            "how-to/build-pipelines/how-to-structure-a-pipeline",
            "how-to/build-pipelines/how-to-materialize-pipeline-outputs",
            "how-to/build-pipelines/how-to-partition-tables-in-a-pipeline",
          ],
        },
        {
          type: "category",
          label: "Publish",
          items: [
            "how-to/publish/how-to-write-audit-publish",
            "how-to/publish/how-to-bring-data-to-production",
            "how-to/publish/how-to-name-branches",
            "how-to/publish/how-to-clean-up-branches",
            "how-to/publish/how-to-handle-merge-conflicts",
          ],
        },
        {
          type: "category",
          label: "Consume",
          items: [
            "how-to/consume/how-to-query-tables",
            "how-to/consume/how-to-download-data-from-bauplan",
            "how-to/consume/how-to-read-bauplan-tables-from-other-engines",
            "how-to/consume/how-to-build-a-data-app",
            "how-to/consume/how-to-answer-questions-with-an-agent",
          ],
        },
        {
          type: "category",
          label: "Operate",
          items: [
            "how-to/operate/how-to-debug-a-failed-pipeline",
            "how-to/operate/how-to-roll-back-a-table",
            "how-to/operate/how-to-backfill-a-table",
            "how-to/operate/how-to-migrate-tables",
          ],
        },
        {
          type: "category",
          label: "Performance",
          items: [
            "how-to/performance/how-to-speed-up-reads",
            "how-to/performance/how-to-choose-what-to-materialize",
            "how-to/performance/how-to-run-incremental-workloads",
            "how-to/performance/how-to-run-jobs-concurrently",
          ],
        },
      ],
    },
    {
      type: "category",
      label: "Integrations",
      link: {
        type: "doc",
        id: "integrations/index",
      },
      collapsed: true,
      items: [
        {
          type: "category",
          label: "Orchestrators",
          collapsed: true,
          link: {
            type: "doc",
            id: "integrations/orchestrators/index",
          },
          items: [
            "integrations/orchestrators/airflow",
            "integrations/orchestrators/temporal",
            "integrations/orchestrators/dagster",
            "integrations/orchestrators/dbos",
            "integrations/orchestrators/prefect",
            "integrations/orchestrators/orchestra",
          ],
        },
        {
          type: "category",
          label: "Interactive notebooks and data apps",
          collapsed: true,
          link: {
            type: "doc",
            id: "integrations/notebooks-data-apps/index",
          },
          items: [
            "integrations/notebooks-data-apps/jupyter-notebooks",
            "integrations/notebooks-data-apps/marimo",
            "integrations/notebooks-data-apps/streamlit",
          ],
        },
        {
          type: "category",
          label: "Warehouses and Lakehouses",
          collapsed: true,
          link: {
            type: "doc",
            id: "integrations/warehouses-lakehouses/index",
          },
          items: [
            "integrations/warehouses-lakehouses/snowflake-inbound",
            "integrations/warehouses-lakehouses/snowflake-outbound",
            "integrations/warehouses-lakehouses/big-query-inbound",
            "integrations/warehouses-lakehouses/big-query-outbound",
            "integrations/warehouses-lakehouses/r2-cloudflare-object-storage",
          ],
        },
        {
          type: "category",
          label: "BI tools",
          collapsed: true,
          link: {
            type: "doc",
            id: "integrations/bi-tools/index",
          },
          items: [
            "integrations/bi-tools/metabase",
            "integrations/bi-tools/textql",
          ],
        },
        {
          type: "category",
          label: "Data Integration and ELT Tools",
          collapsed: true,
          link: {
            type: "doc",
            id: "integrations/data-int-and-etl/index",
          },
          items: [
            "integrations/data-int-and-etl/fivetran",
            "integrations/data-int-and-etl/estuary",
          ],
        },
        {
          type: "doc",
          id: "integrations/dbt/index",
          label: "DBT",
          className: "sidebar-standalone-header",
        },
      ],
    },
    "faq",
  ],
  referenceSidebar: [
    "reference/cli",
    {
      type: "category",
      label: "SDK",
      collapsed: false,
      items: sdkPages,
    },
  ],
};
