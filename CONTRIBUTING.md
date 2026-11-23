# Contributing to KyteStore

Start with the [build guide](docs/publish/build.md) and the [test guide](tests/README.md). Run the cases that exercise your change. For a storage or protocol change, describe the caller-visible behavior and how you verified it. A small reproduction, the backend and build options help reviewers distinguish a software regression from a device-specific result.

Use Clang with libc++ for all routine builds and tests. Keep C++ source compatible with libstdc++.

GitHub Actions runs the full `kytestore_ut` suite on pull requests, pushes to `main`, and manual runs of the CI workflow. It builds with Clang and libc++, enables Photon, SPDK, io_uring engine tests and fault injection, and runs the Prometheus integration inside the metrics test. A disposable MySQL 8.4 service exercises the metastore and multi-instance RootServer. The job runs on a Linux VM with temporary AIO images. Its `full-ut-results` artifact contains per-case results, JUnit output and diagnostic logs. [CI workflow](.github/workflows/ci.yml) · [Test guide](tests/README.md)

## Documentation and comments

Write the repository README and source comments in English. Explain the constraint a maintainer needs to preserve, such as which thread owns a DMA buffer, when a journal entry is durable, or which errors allow a retry. Document public API units, limits and failure semantics alongside the interface. Design discussions may use English or Chinese. Give readers enough context to follow a decision using material available in the repository or at a public upstream source. [Documentation layout](docs/AGENTS.md)

Use repository-relative links, loopback addresses for local examples, and a caller-selected directory for disk images. A performance report should identify the revision, workload, backend, device class, toolchain and measurement method. Use stable labels for machines and paths when publishing logs, manifests or profiles. Preserve measured values and state any redactions in the published copy.

## Commits and pull requests

Use a short English subject that describes the change in the imperative mood, for example `Reject stale replica IDs before appending`. Follow the existing subject style. For changes to persistence, public interfaces or performance, use the body to explain the previous behavior, the reason for the change and the relevant test results. A public issue or discussion link can supply additional context.

Keep each commit focused enough to review and revert independently. Preserve contributor attribution, upstream notices and patch provenance. Choose a Git author address you intend to publish. Review the staged diff, commit message and trailers before sharing them.

## Preparing a public release

Check the branches and tags intended for release, including earlier versions of tracked files. Review commit authors and committers, messages, and the contents and member metadata of compressed test evidence. Identify published benchmark bundles by their digest. If a public copy requires redaction, give it its own digest and keep its relationship to the original clear.

The project uses [AGPL-3.0-only](LICENSE). Include the applicable license texts and notices for dependencies distributed with a release. The [third-party inventory](THIRD_PARTY.md) identifies the upstream projects and patches used by the build.
