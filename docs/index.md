<!-- Modified for the I2Tunimib SemTx integration. -->

# Documentation index

All pages in `docs/`, ordered by reader. The [README at the repository
root](../README.md) is the short entry page; the [project description](./README.md)
is the long text on the editor, its architecture and its API.

## Install and use

- [Requirements](./requirements.md): Docker, platforms that were checked, browsers, host size
- [Deterministic walkthrough](./prototype-quickstart.md): a first run without an LLM key
- [User guide](./user-guide.md): the main tasks in the order you meet them
- [Project description, installation and use](./README.md)
- [SemTx](./semtx.md)
- [Plugins](./plugins.md)
- [Portable Task packages](./task-packages.md)
- [Design from a deployment artifact or from code](./design-from-artifact.md): import an inLUMEN bundle, an Argo workflow or a ZIP of code as a design
- [Pipeline run outputs and lineage](./operations/run-artifacts.md)
- [Troubleshooting](./troubleshooting.md)

## Operate

- [Production multi-user deployment](./production-multi-user.md)
- [Upgrade from Beta 6](./upgrade.md): in-place upgrade, settings that changed, rollback
- [Migrations](./migrations/README.md): the schema version of the database and the rule for 1.x
- [Hardening and operations](./hardening-and-operations.md)
- [Authenticated uploads and codegen inputs](./operations/authenticated-file-inputs.md)
- [Argo bundle release check](./operations/argo-bundle-verification.md)
- [Deploy a candidate and test concurrent pipeline design and execution](./vm-load-test.md)

## Formats and reference

- [File formats and API versions](./reference/formats.md): where each schema is, its version field, and what happens with an unknown version
- Published JSON schemas: [`contracts/v4`](../contracts/v4/README.md) (current artifact contract), [`contracts/v3`](../contracts/v3/README.md), [`contracts/v2`](../contracts/v2/README.md) (also holds the Project JSON schema), [`contracts/task-package-v1`](../contracts/task-package-v1/README.md) and its [compatibility rule](../contracts/task-package-v1/COMPATIBILITY.md)
- [Artifact contract v2 to v3](./migrations/artifact-contract-v2-to-v3.md)
- [Artifact contract v3 to v4](./migrations/artifact-contract-v3-to-v4.md)
- [Repository structure](./repository-structure.md): what each folder holds and where a new file goes
- [Contribution guide](../CONTRIBUTING.md): development setup, tests, pull requests

## Architecture decisions

- [ADR 0001: V2 export and output contracts](./adr/0001-export-output-contracts.md)
- [ADR 0002: Native background pipeline execution](./adr/0002-native-background-execution.md)
- [ADR 0003: Port types derived from artifact contracts](./adr/0003-port-types-from-artifact-contracts.md)
- [ADR 0004: Parallel Map runs per item, closed by Collect](./adr/0004-parallel-map-and-collect.md)
- [ADR 0005: Pipeline design and code generation as libraries](./adr/0005-design-and-codegen-libraries.md)

## Releases

- [Release plan and roadmap](./release-plan.md): the history of the beta plans and the release candidate, and what comes after 1.0.0
- [Plan for the first stable release (1.0.0)](./stable-release-plan.md): criteria, gaps, workstreams and decisions
- [Release records](./releases/README.md): plans, release notes, verification records and evidence of each release, one folder per release; the current release is [1.0.0](./releases/v1.0.0/release-notes.md) (2026-11-29)
- [Changelog](../CHANGELOG.md): the main changes of each release
- [Support and versioning policy](./support-policy.md): what 1.x keeps stable and which releases get security fixes
