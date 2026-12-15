# Changelog

## [0.2.1](https://github.com/no-std-rs/micro-h2/compare/v0.2.0...v0.2.1) (2026-12-15)


### Bug Fixes

* update dependencies to resolve RustSec advisories ([#20](https://github.com/no-std-rs/micro-h2/issues/20)) ([abfb804](https://github.com/no-std-rs/micro-h2/commit/abfb8045c8e45d7d4500ed31c25632f96f96e4de))

## [0.2.0](https://github.com/no-std-rs/micro-h2/compare/v0.1.0...v0.2.0) (2026-10-11)


### ⚠ BREAKING CHANGES

* completing padded streamed DATA now requires
  `finish_data_with_length` with the unpadded content length. Invalid HTTP
  messages and unsupported trailers are rejected before delivery.

### Bug Fixes

* **micro-h2:** validate stream states and HTTP fields ([#8](https://github.com/no-std-rs/micro-h2/issues/8)) ([422ff4e](https://github.com/no-std-rs/micro-h2/commit/422ff4e370e5a6ad24965a068443ec03a45371ac))

## [0.1.0](https://github.com/no-std-rs/micro-h2/compare/repository-bootstrap...v0.1.0) (2026-10-08)


### ⚠ BREAKING CHANGES

* preserve HPACK state and enforce HTTP/2 limits

### Bug Fixes

* **micro-h2:** preserve HPACK state and enforce HTTP/2 limits ([#3](https://github.com/no-std-rs/micro-h2/issues/3)) ([c91580c](https://github.com/no-std-rs/micro-h2/commit/c91580c011c723fa39192ebbb556ca1080306347))

Release notes are maintained by Runnerless release-please.
