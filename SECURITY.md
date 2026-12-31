# Security policy

## Project status

valkey-cube is in pre-release development, starting with `v0.1.0-preview.1`. Identify the affected version tag, commit or image digest in your report. If you tested `main`, include the result.

## Report a vulnerability privately

Keep vulnerability details out of public issues, pull requests and discussions. This applies to the manager, admission webhooks, `valkey-tool`, container images and Kubernetes manifests.

1. Open [Security for eimsound/valkey-cube](https://github.com/eimsound/valkey-cube/security).
2. Choose **Report a vulnerability** and submit the report privately.
3. If GitHub does not show that option, open a [public issue](https://github.com/eimsound/valkey-cube/issues/new) titled "Request for a private security contact". Ask only for a private channel. Wait for a maintainer to provide one before sharing details.

## What to include in the private report

- Name the affected component and give its commit, image tag or digest.
- Include the Valkey and Kubernetes versions. Specify Cluster or Sentinel and any relevant settings, such as the backup method or TLS configuration.
- Describe the expected behavior, what happened and who could gain access to which data or operations. List the permissions the issue requires.
- Give steps to reproduce the problem in an isolated environment with synthetic data. Include a minimal manifest and relevant log excerpts if they help reproduce it.
- Describe any workaround you tested.

Remove real credentials, Kubernetes Secret values, TLS private keys, S3 access keys, session tokens, kubeconfigs and customer data from all examples and attachments.

## Coordinate disclosure

Use the private channel to agree on a fix and a disclosure date with the maintainers. Keep the reproduction and affected deployment details private while the maintainers investigate and prepare a fix.
