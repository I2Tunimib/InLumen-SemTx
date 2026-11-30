<!-- Modified for the I2Tunimib SemTx integration. -->

# I2Tunimib-SemTx

I2Tunimib-SemTx is a fork of inLUMEN that integrates SemT-X for semantic table
enrichment. Add a **SemT** Task for each operation you need and choose Setup,
Modification, Reconciliation, Extension or Export in its inspector. Each Task
passes its table and annotations through inLUMEN’s standard artifact contract.

[Set up and use SemTx](docs/semtx.md)

## About inLUMEN

inLUMEN is a web editor for AI, machine learning and data pipelines, developed
by SINTEF in the DATAPACT project. A user draws the pipeline as a graph, by hand
or with a chat agent that edits the graph from a description of the goal. inLUMEN
then generates the code of each step, runs the pipeline in the background with
Dagster, and exports it as a Dagster project or an Argo Workflow. It records the
decisions of the user and of the agents as provenance.

![SemTx workflow in the inLUMEN editor, with the SemT operation inspector open](docs/images/semtx-workflow.png)

## Where to start

| Goal | Page |
|---|---|
| Try inLUMEN on one computer, without an LLM key | [Deterministic walkthrough](docs/prototype-quickstart.md) |
| Install it for several users, with Keycloak and PostgreSQL | [Production multi-user deployment](docs/production-multi-user.md) |
| Use the design agent and the code generator from Python | [The `inlumen-agents` library](packages/agents/README.md) |

## Requirements

- Docker with Docker Compose. The recorded release checks ran on macOS ARM64 with Docker Desktop; the reference deployment runs on a Linux VM; Windows was not checked.
- Python 3 on the host for the configuration step of the walkthrough.
- A current browser: Safari 16.4, Chrome 111 or Firefox 128, or newer.

Details: [requirements](docs/requirements.md).

## More

- [Documentation index](docs/index.md): all guides, the reference and the architecture decisions
- [User guide](docs/user-guide.md) and [troubleshooting](docs/troubleshooting.md)
- [Changelog](CHANGELOG.md)
- [Project description](docs/README.md): the editor, its architecture, installation details and the API
- [Release records](docs/releases/README.md): release notes and verification records of each release
- [Contribution guide](CONTRIBUTING.md)
- [Security policy](SECURITY.md)
- [License: Apache License 2.0](LICENSE)

Status: the current release is 1.0.0, the first stable version, released on
2026-11-29 ([release notes](docs/releases/v1.0.0/release-notes.md),
[what was not verified](docs/releases/v1.0.0/release-notes.md#not-verified-in-this-release),
[support policy](docs/support-policy.md)).
