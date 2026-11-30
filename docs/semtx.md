# SemTx

SemTx connects the [SemT-X backend](https://i2tunimib.github.io/I2T-docs/)
to [DATAPACT inLUMEN](https://github.com/DATAPACT/inLUMEN). In the editor,
**SemT** is one reusable Task type. Add an instance for each operation and
configure it in the inspector. The same workflow can include ordinary Python
Tasks and other inLUMEN steps.

![The inLUMEN canvas with the SemT plugin in the Library and reconciliation selected in the inspector](images/semtx-workflow.png)

## Configure the I2T connection

1. Set `INLUMEN_SEMT_API_URL` in the inLUMEN environment to the URL of your I2T
   backend. The gateway and pipeline containers both need to reach it. For a
   private deployment, see [Tools on a private address](plugins.md#tools-on-a-private-address).
2. Start the [inLUMEN stack](prototype-quickstart.md). In the editor, open
   **Library → Lab → Plugins**, add a **SemT** Task, then use **Check endpoint**
   in the inspector.
3. Enter an I2T bearer token in **SemT API token** on each Modification,
   Reconciliation, or Extension instance. Use the **Service ID**, **Column
   name**, and **Service parameters** fields to select and configure the I2T
   operation. The token is stored as a runtime secret.

The generated SemT runtime is deterministic. SEMT-only generation and
execution do not require an LLM key.

## Build a workflow

Start with a File Source containing one CSV or JSON table. Add a SemT
**Setup** instance, add the enrichment operations you need, and finish with
SemT **Export** and a File Destination. For example, a cities workflow can
reconcile a city name, extend it with a country property, and pass the
enriched table to a Python Task.

| Operation | What it does |
| --- | --- |
| Setup | Normalizes CSV or JSON into a SemT table artifact. |
| Modification | Calls an I2T modifier and applies its updates to the table. |
| Reconciliation | Adds entity candidates and match metadata to the selected column. |
| Extension | Adds columns or properties, using entity IDs from reconciliation when available. |
| Export | Publishes the records and native SemT table, including cell and column annotations, as JSON. |

Every SemT Task reads one connected artifact and publishes one JSON artifact.
The table stays in the pipeline through Setup and Export. Select **Run** to
execute with inLUMEN’s bundled runner, or export the same graph as a Dagster
project or an Argo Workflow.

![The completed pipeline run shows a JSON preview of the destination artifact](images/semtx-run-output.png)

## Import a SemT Python export

Choose the `.py` file from **Import**. The importer reads supported operation
calls and their static arguments without executing the file. Attach the
original table to the Source, review any settings that the Python file
computes dynamically, and enter the required tokens before running.

## Verification

Local verification covered a CSV source, all five operations, an ordinary
Python Task, and a downloadable destination artifact. The I2T API fixture
checked that reconciliation IDs reached Extension and that the final JSON
preserved the metadata. The exported Argo Workflow passed static validation.
A live I2T deployment and execution on an Argo cluster remain to be verified.

See the [integration tests](../backend/tests/test_semt_integration.py) and the
[Apache 2.0 license](../LICENSE).
