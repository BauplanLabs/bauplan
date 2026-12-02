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
            "how-to/organize-code/structure-a-bauplan-repository",
            "how-to/organize-code/structure-a-bauplan-project",
            "how-to/organize-code/share-code-across-projects",
            "how-to/organize-code/organize-sql-files",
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
            "how-to/ingest-from-a-source/ingest-cdc-files",
            "how-to/ingest-from-a-source/stream-cdc-into-bauplan",
            "how-to/ingest-from-a-source/ingest-scheduled-database-dumps",
            "how-to/ingest-from-a-source/ingest-from-an-api",
            "how-to/ingest-from-a-source/register-existing-iceberg-tables",
          ],
        },
        {
          type: "category",
          label: "Import and lay out tables",
          items: [
            "how-to/import-and-lay-out-tables/organize-the-lakehouse",
            "how-to/import-and-lay-out-tables/lay-out-data-on-object-storage",
            "how-to/import-and-lay-out-tables/choose-between-managed-and-external-tables",
            "how-to/import-and-lay-out-tables/partition-tables-at-import-time",
            "how-to/import-and-lay-out-tables/control-types-at-import",
            "how-to/import-and-lay-out-tables/transform-data-at-import-time",
          ],
        },
        {
          type: "category",
          label: "Build pipelines",
          items: [
            "how-to/build-pipelines/set-up-a-project",
            "how-to/build-pipelines/write-a-pipeline",
            "how-to/build-pipelines/add-expectations-to-a-pipeline",
            "how-to/build-pipelines/parametrize-a-pipeline",
            "how-to/build-pipelines/structure-a-pipeline",
            "how-to/build-pipelines/materialize-pipeline-outputs",
            "how-to/build-pipelines/partition-tables-in-a-pipeline",
          ],
        },
        {
          type: "category",
          label: "Publish",
          items: [
            "how-to/publish/write-audit-publish",
            "how-to/publish/bring-data-to-production",
            "how-to/publish/name-branches",
            "how-to/publish/clean-up-branches",
            "how-to/publish/handle-merge-conflicts",
          ],
        },
        {
          type: "category",
          label: "Consume",
          items: [
            "how-to/consume/query-tables",
            "how-to/consume/download-data-from-bauplan",
            "how-to/consume/read-bauplan-tables-from-other-engines",
            "how-to/consume/build-a-data-app",
            "how-to/consume/answer-questions-with-an-agent",
          ],
        },
        {
          type: "category",
          label: "Operate",
          items: [
            "how-to/operate/debug-a-failed-pipeline",
            "how-to/operate/roll-back-a-table",
            "how-to/operate/backfill-a-table",
            "how-to/operate/migrate-tables",
          ],
        },
        {
          type: "category",
          label: "Performance",
          items: [
            "how-to/performance/speed-up-reads",
            "how-to/performance/choose-what-to-materialize",
            "how-to/performance/run-incremental-workloads",
            "how-to/performance/run-jobs-concurrently",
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
