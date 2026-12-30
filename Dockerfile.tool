# Build stage for ephemeral valkey-tool binary (Backup Job / Restore InitContainer)
ARG BASE_IMAGE=mcr.microsoft.com/dotnet/runtime-deps:11.0-resolute-chiseled
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:11.0 AS build
ARG BUILDPLATFORM
ARG BUILDARCH
ARG TARGETOS=linux
ARG TARGETARCH

RUN apt-get update \
    && apt-get install -y --no-install-recommends clang zlib1g-dev \
    && if [ "${BUILDARCH}" != "${TARGETARCH}" ]; then \
         case "${TARGETARCH}" in \
           arm64) apt-get install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross ;; \
           amd64) apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu libc6-dev-amd64-cross ;; \
         esac; \
       fi \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY ["*NuGet.Confi[g]", "*nuget.confi[g]", "Directory.Build.prop[s]", "Directory.Packages.prop[s]", "./"]
COPY ["src/ValkeyCube.Protocol/ValkeyCube.Protocol.csproj", "src/ValkeyCube.Protocol/"]
COPY ["src/ValkeyCube.Storage/ValkeyCube.Storage.csproj", "src/ValkeyCube.Storage/"]
COPY ["src/ValkeyCube.Tool/ValkeyCube.Tool.csproj", "src/ValkeyCube.Tool/"]
RUN case "${TARGETARCH:-amd64}" in \
      amd64) DOTNET_ARCH="x64" ;; \
      arm64) DOTNET_ARCH="arm64" ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && RID="${TARGETOS:-linux}-${DOTNET_ARCH}" \
    && dotnet restore "src/ValkeyCube.Tool/ValkeyCube.Tool.csproj" -r "$RID"

COPY src/ src/
RUN case "${TARGETARCH:-amd64}" in \
      amd64) DOTNET_ARCH="x64" ;; \
      arm64) DOTNET_ARCH="arm64" ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && RID="${TARGETOS:-linux}-${DOTNET_ARCH}" \
    && dotnet publish "src/ValkeyCube.Tool/ValkeyCube.Tool.csproj" -c Release -r "$RID" -p:PublishAot=true -p:TrimmerSingleWarn=false -warnaserror --no-restore -o /app/publish-tool

# Runtime stage
FROM ${BASE_IMAGE} AS runtime
WORKDIR /
COPY --from=build /app/publish-tool/valkey-tool /valkey-tool

USER 65532:65532

ENTRYPOINT ["/valkey-tool"]
