# valkey-cube

A Kubernetes operator built with C#/.NET using Cubebuilder, `KubeMachinery`, and `ControllerRuntime`.
Projects default to **.NET Native AOT** (`<PublishAot>true</PublishAot>`) for fast startup, low memory footprint, and a minimal `mcr.microsoft.com/dotnet/runtime-deps:11.0-resolute-chiseled` container image running `/manager`.

## Getting Started

### Prerequisites
- .NET 11 SDK (with Native AOT prerequisites such as `clang` and `zlib1g-dev` for `make publish`)
- Make installs `ControllerTools.Cli` in `bin/` if `controller-gen` is unavailable on PATH.
- `kubectl` and `kustomize`
- Access to a Kubernetes cluster

### Build & Test
```sh
dotnet build ValkeyCube.slnx
dotnet test ValkeyCube.slnx
```

### Publish Native AOT Binary
```sh
make publish
```

### Generate Manifests, DeepCopy & AOT Serialization Code
```sh
make manifests generate
```

### Run Locally
```sh
make install
make run
```

### Build & Deploy to Cluster
The generated `Dockerfile` compiles a Native AOT `/manager` executable and packages it into a minimal non-root `mcr.microsoft.com/dotnet/runtime-deps:11.0-resolute-chiseled` (or custom `BASE_IMAGE`) image:
```sh
make docker-build IMG=<some-registry>/valkey-cube:tag
make deploy IMG=<some-registry>/valkey-cube:tag
```