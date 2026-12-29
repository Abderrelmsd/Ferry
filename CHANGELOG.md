# Changelog

All notable changes to Ferry are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). While the major version is 0, a minor version can contain breaking changes.

## [Unreleased]

### Changed

- Depends on `Abderrelmsd.Bedrock` 0.6.0, `Abderrelmsd.Mesh` 0.4.1, `Abderrelmsd.Metronome` 0.2.0, `Abderrelmsd.Silo` 0.4.1, `Abderrelmsd.Weave` 0.4.1; the package version is 0.3.1.
- Requires .NET 11 (was .NET 10), with the newest stable libraries; the package version is 0.3.0.
- Now includes the work from the feature branches (`feature/csv-text`, `feature/preview-xlsx`); the package version is 0.2.1. Earlier history lives on those branches.
- NuGet package ID is now `Abderrelmsd.Ferry` (the `Abderrelmsd.` prefix avoids clashes on nuget.org). Namespaces and assembly names are unchanged. Packages come from nuget.org, so the GitHub Packages feed and its sign-in are gone from `nuget.config` and CI.
- Internal package references aligned to the versions now in this set: Bedrock 0.1.0 to 0.4.1, Silo 0.1.0 to 0.2.1.

### Added

- GitHub Actions workflow that restores, builds, tests and packs on every push and pull request.
- `SECURITY.md` and this changelog.
- Package license (MIT) and tags in the NuGet package metadata.

### Removed

- Names of unreleased packages from the feed mapping in `nuget.config`.

## [0.1.0]

The version current when this repository was made public. Earlier history was not kept in this file.
