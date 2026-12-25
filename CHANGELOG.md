# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v1.22.0 - 2026-12-25

- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`
- :tada: Add `Type` environment input, rendered with the 2525E type picker via `@widget`, to set the symbol devices are submitted with

### v1.21.0

- :arrow_up: Update Core Dependencies

### v1.20.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v1.19.0

- :arrow_up: Update Core Dependencies

### v1.18.0

- :arrow_up: Update Core Dependencies
- :rocket: Submit positions as the named `position` schema to the `/connection/:connection/submit` API instead of the legacy `/layer/:layer/cot` API
- :arrow_up: Update `@tak-ps/etl` to `10.21.0`

### v1.17.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v1.16.0

- :arrow_up: Update Core Dependencies

### v1.15.0

- :arrow_up: Update Core Dependencies

### v1.14.0

- :arrow_up: Update Core Dependencies

### v1.13.0

- :arrow_up: Update Core Dependencies

### v1.12.0

- :arrow_up: Update Core Dependencies

### v1.11.0

- :arrow_up: Update Core Dependencies

### v1.10.0

- :arrow_up: Update Core Dependencies

### v1.9.0

- :arrow_up: Update Core Dependencies

### v1.8.0

- :arrow_up: Update Core Deps

### v1.7.0

- :arrow_up: Update Core Deps

### v1.6.0

- :arrow_up: Update Core Deps

### v1.5.0

- :bug: Convert KM/H to M/S

### v1.4.0

- :bug: Remove Events field

### v1.3.1

- :bug: Typescript was throwing an error on a deep child dependency

### v1.3.0

- :tada: Pull in Device Callsign

### v1.2.0

- :rocket: Add Callsign and make Hostile

### v1.1.1

- :bug: Fix TS build

### v1.1.0

- :tada: Pass through objects with a 48 hour timeout

### v1.0.0

- :rocket: Initial Approach
