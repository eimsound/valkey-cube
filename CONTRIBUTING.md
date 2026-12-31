# Contributing to valkey-cube

Use [GitHub Issues](https://github.com/eimsound/valkey-cube/issues) to report a bug or propose a change. For a reconciliation bug, include the operator commit, Valkey and Kubernetes versions, a minimal manifest and the conditions under `status.conditions`. Remove credentials and private data. Report suspected vulnerabilities through the [security policy](SECURITY.md).

## Set up a checkout

Create a branch from `main` and run the commands below at the repository root. Install the .NET 11 SDK and GNU Make. The [Makefile](Makefile) uses Bash. For Native AOT on Debian or Ubuntu, install `clang` and `zlib1g-dev`.

The [manager project](ValkeyCube.csproj) references `Cubebuilder.KubeMachinery` and `Cubebuilder.ControllerRuntime`. Make installs `Cubebuilder.ControllerTools.Cli` as `bin/controller-gen`. All three packages use version `0.1.0-preview.1` from NuGet.org. You can build without a local package feed or a Cubebuilder checkout.

## Find the code and tests

| Directory | Responsibility | Focused tests |
| --- | --- | --- |
| [Api/](Api/) | Resource types, defaults and validation rules | [Tests/Api/](Tests/Api/) |
| [Webhooks/](Webhooks/) | Admission checks for topologies and users | [Tests/Webhooks/](Tests/Webhooks/) |
| [Workloads/](Workloads/) | Pods, claims, Services, disruption budgets and backup Jobs | [Tests/Workloads/](Tests/Workloads/) |
| [Observation/](Observation/) | Kubernetes inventory, Valkey probes and topology health | [Tests/Observation/](Tests/Observation/) |
| [Planning/](Planning/) | Membership, slot migration and scaling decisions | [Tests/Planning/](Tests/Planning/) |
| [Execution/](Execution/) | Operation checkpoints, transitions and backup coordination | [Tests/Execution/](Tests/Execution/) |
| [Controllers/](Controllers/) | Reconciliation and status updates for the six resources | [Tests/Controllers/](Tests/Controllers/) |
| [Metrics/](Metrics/) | Prometheus gauges and counters | [ControlPlaneWireIntegrationTests](Tests/Integration/ControlPlaneWireIntegrationTests.cs) |
| [src/ValkeyCube.Protocol/](src/ValkeyCube.Protocol/) | RESP3, replication and the tool command contract | [Tests/Protocol/](Tests/Protocol/) |
| [src/ValkeyCube.Storage/](src/ValkeyCube.Storage/) | S3 transfers, manifests and cold restore | [Tests/Storage/](Tests/Storage/) |
| [src/ValkeyCube.Tool/](src/ValkeyCube.Tool/) | The `capture`, `upload` and `restore` commands | [ValkeyToolCliTests](Tests/Storage/ValkeyToolCliTests.cs) |
| [Tests/](Tests/) | Shared fixtures and lifecycle tests | [Tests/Integration/](Tests/Integration/) |

## Build and run a focused test

`make build` regenerates manifests and C# code before building `ValkeyCube.slnx`. For a change to reader or shard scaling, run the planning tests in `ScalingTests`.

```sh
make build
dotnet test Tests/ValkeyCube.Tests.csproj --filter 'FullyQualifiedName~ValkeyCube.Tests.Planning.ScalingTests'
```

The protocol and storage tests have separate projects. The storage project also tests the tool commands.

```sh
dotnet test Tests/Protocol/ValkeyCube.Protocol.Tests.csproj
dotnet test Tests/Storage/ValkeyCube.Storage.Tests.csproj
```

## Keep the contracts consistent

Follow the [project principles](.agents/PRINCIPLES.md) when changing reconciliation.

- Edit the C# types and markers that `controller-gen` reads. Run `make manifests` for CRDs, role permissions, webhooks and apply configurations. Run `make generate` for DeepCopy methods and Native AOT serialization metadata. Commit the generated changes with their inputs.
- Keep Valkey commands and RESP3 parsing in `ValkeyCube.Protocol`. Use [ValkeyToolContract](src/ValkeyCube.Protocol/ValkeyToolContract.cs) for the flags and file names that workload templates and `valkey-tool` share.
- Keep observation read-only. Pass observed state and policy inputs to pure planning functions. Test each decision without a Kubernetes client, a Valkey connection or a system clock.
- Serialize planned changes through `status.operation` on each target. Check health and replication progress before switching primaries. Leave unexpected failover to Valkey quorum.
- Manage member Pods and claims directly. Preserve the default retention policy and respect [field ownership](docs/src/scaling.md#assign-each-field-to-one-writer) when applying changes.

## Check the build

```sh
make lint
make test
make publish-all
```

The [lint workflow](.github/workflows/lint.yml) checks formatting and builds with warnings as errors. The [test workflow](.github/workflows/test.yml) runs the solution tests. With the opt-in settings below unset, the tests use a fake Kubernetes client and local servers for admission, health and metrics checks.

`make publish-all` writes `bin/publish/ValkeyCube` and `bin/publish-tool/valkey-tool`. Both Native AOT builds must finish with zero warnings. Fix every trimming and AOT diagnostic, including `IL2xxx` and `IL3xxx`. Do not suppress warnings.

To build both images locally, install Docker and choose tags for the manager and the tool.

```sh
make docker-build-all IMG=valkey-cube:dev TOOL_IMG=valkey-tool:dev
```

Use `kubectl` and `kustomize` for [deployment](README.md#deploy-the-operator).

## Run optional integration tests

### Live Valkey with Docker

Use a non-root Linux account with Docker access. The host must reach container bridge addresses and support bind mounts. The live tests run `valkey/valkey:9` and check for Valkey 9.2.2.

```sh
VALKEY_DOCKER_TEST=1 dotnet test ValkeyCube.slnx -m:1
```

The lifecycle tests run Valkey and Sentinel in containers. They simulate Kubernetes scheduling, volume projection and Job status. The tests run `valkey-tool` in the test process against a local S3 server.

### EnvTest

Point `KUBEBUILDER_ASSETS` at a directory with `kube-apiserver` and `etcd`. Replace the example path below. [EnvTestSuiteTests](Tests/EnvTestSuiteTests.cs) checks that the local control plane starts.

```sh
KUBEBUILDER_ASSETS=/path/to/assets dotnet test Tests/ValkeyCube.Tests.csproj --filter 'FullyQualifiedName~EnvTestSuiteTests'
```

### Kind

To run the [end-to-end workflow](.github/workflows/test-e2e.yml) locally, install Docker with Buildx, `kind`, `kubectl` and Helm 3 alongside Bash, GNU Make and the .NET 11 SDK.

```sh
make test-e2e
```

`hack/test-e2e.sh` chooses a unique `KIND_CLUSTER` name and creates a fresh cluster with a temporary kubeconfig. It never reuses an existing cluster. On exit it removes the cluster, temporary files and local manager and Valkey image tags.

The script runs `helm lint --strict`, checks the generated CRDs with a server-side dry run and installs the [Helm chart](dist/chart/) with cert-manager disabled. It waits for CRD establishment and the manager rollout, then creates `ValkeyCluster/smoke` with TLS disabled.

Valkey runs with `ulimit -n 1024` and `spec.config.maxclients` unset. [E2eTests](Tests/E2eTests.cs) waits up to five minutes for the `Ready` condition and checks that `status.phase` is `Ready` and `status.readyShards` is `3`.

Set `KIND_NODE_IMAGE` to override the Kind node image or `VALKEY_IMAGE` to change the Valkey base image (default `valkey/valkey:9.2.2`). Use `KIND`, `KUBECTL` and `DOTNET` to override executable paths.

## Preview the documentation

Install `uv` and update the English and Simplified Chinese pages together. Follow the [documentation guide](docs/README.md) to preview both languages. Run the same strict Zensical build as the [documentation workflow](.github/workflows/docs.yml).

```sh
(cd docs && uv run --locked zensical serve)
(cd docs && uv run --locked zensical build --clean --strict)
```

## Submit a pull request

Open a pull request against `main` and link the related issue. Describe the behavior before and after the change. Include a regression test for a bug fix. List the checks you ran and any checks you skipped. Update the affected samples, documentation and [unreleased changelog](CHANGELOG.md#unreleased) for user-visible changes.

Submit only material you have the right to contribute. Preserve applicable copyright and license notices. Contributions follow the [Apache License, Version 2.0](LICENSE).
