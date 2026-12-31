# Build stage for ValkeyCube Operator manager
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

COPY ["ValkeyCube.csproj", "Directory.Build.props", "./"]
COPY ["src/ValkeyCube.Protocol/ValkeyCube.Protocol.csproj", "src/ValkeyCube.Protocol/"]
COPY ["src/ValkeyCube.Storage/ValkeyCube.Storage.csproj", "src/ValkeyCube.Storage/"]
RUN case "${TARGETARCH:-amd64}" in \
      amd64) DOTNET_ARCH="x64" ;; \
      arm64) DOTNET_ARCH="arm64" ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && RID="${TARGETOS:-linux}-${DOTNET_ARCH}" \
    && dotnet restore "ValkeyCube.csproj" -r "$RID"

COPY . .
RUN case "${TARGETARCH:-amd64}" in \
      amd64) DOTNET_ARCH="x64" ;; \
      arm64) DOTNET_ARCH="arm64" ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && RID="${TARGETOS:-linux}-${DOTNET_ARCH}" \
    && dotnet publish "ValkeyCube.csproj" -c Release -r "$RID" -p:PublishAot=true -p:TrimmerSingleWarn=false -warnaserror --no-restore -o /app/publish

# Runtime stage
FROM ${BASE_IMAGE} AS runtime
WORKDIR /
# The chiseled runtime omits the IANA data used by scheduled backups.
COPY --from=build /usr/share/zoneinfo/ /usr/share/zoneinfo/
COPY --from=build /app/publish/ValkeyCube /manager

USER 65532:65532

ENTRYPOINT ["/manager"]
