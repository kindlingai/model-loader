# Changelog

## [0.3.9](https://github.com/kindlingai/model-loader/compare/v0.3.8...v0.3.9) (2026-12-21)


### Bug Fixes

* **transfer,requests:** enable aarch64 sha2 asm and extend lease during wait ([#109](https://github.com/kindlingai/model-loader/issues/109)) ([06f295a](https://github.com/kindlingai/model-loader/commit/06f295a256effc28c7bfa574957a0269d758408a))

## [0.3.8](https://github.com/kindlingai/model-loader/compare/v0.3.7...v0.3.8) (2026-12-19)


### Features

* **p2p,transfer:** prioritize active segment pieces and report per-segment progress ([#107](https://github.com/kindlingai/model-loader/issues/107)) ([5b01eaf](https://github.com/kindlingai/model-loader/commit/5b01eafe367788cca63c8e94d03e7aa2db50ff1c))

## [0.3.7](https://github.com/kindlingai/model-loader/compare/v0.3.6...v0.3.7) (2026-12-19)


### Bug Fixes

* **p2p:** fix no-alloc metadata race and stream requested segments in order ([#105](https://github.com/kindlingai/model-loader/issues/105)) ([6928f04](https://github.com/kindlingai/model-loader/commit/6928f0403d0d333434dd36f62068cd780491599c))

## [0.3.6](https://github.com/kindlingai/model-loader/compare/v0.3.5...v0.3.6) (2026-12-19)


### Bug Fixes

* **p2p:** bootstrap magnet sessions with from_magnet and avoid sparse-file hash scans ([#103](https://github.com/kindlingai/model-loader/issues/103)) ([cb5c2df](https://github.com/kindlingai/model-loader/commit/cb5c2dfc33844351d2b6a584bb931ac003136727))

## [0.3.5](https://github.com/kindlingai/model-loader/compare/v0.3.4...v0.3.5) (2026-12-18)


### Features

* add peer-to-peer WAN distribution and opt-in seeding ([#101](https://github.com/kindlingai/model-loader/issues/101)) ([6c6d5a5](https://github.com/kindlingai/model-loader/commit/6c6d5a5b0d7fc7bd672d27d88f4147146896a3d6))

## [0.3.4](https://github.com/kindlingai/model-loader/compare/v0.3.3...v0.3.4) (2026-12-15)


### Features

* move dedup twins from removing revisions and report removal block reasons ([#100](https://github.com/kindlingai/model-loader/issues/100)) ([6192141](https://github.com/kindlingai/model-loader/commit/6192141b96f40fdf7eb8c055f49257529b4c3520))


### Bug Fixes

* **ci:** simplify model-loader release/promote and remove shared smoke actions ([#97](https://github.com/kindlingai/model-loader/issues/97)) ([9b94f35](https://github.com/kindlingai/model-loader/commit/9b94f35721ee723f7812eb91ee4882e12fc06c02))
* support request TTL leases and prune orphaned pins on purge ([#99](https://github.com/kindlingai/model-loader/issues/99)) ([bc9ce10](https://github.com/kindlingai/model-loader/commit/bc9ce106dd982e9809e43eee073c37053b65db74))

## [0.3.3](https://github.com/kindlingai/model-loader/compare/v0.3.2...v0.3.3) (2026-12-15)


### Bug Fixes

* **release:** resolve loader drafts and validate Promote candidates ([#95](https://github.com/kindlingai/model-loader/issues/95)) ([3d6d7e6](https://github.com/kindlingai/model-loader/commit/3d6d7e6bc9c8a2a2d33daf4fcd758aa8e99333d0))

## [0.3.2](https://github.com/kindlingai/model-loader/compare/v0.3.1...v0.3.2) (2026-12-14)


### Features

* report held revisions and purge unpinned copies by request ([#91](https://github.com/kindlingai/model-loader/issues/91)) ([d02d19a](https://github.com/kindlingai/model-loader/commit/d02d19ae43a964aba68140d048ea14bc3f952de6))

## [0.3.1](https://github.com/kindlingai/model-loader/compare/v0.3.0...v0.3.1) (2026-12-13)


### Features

* reserve free space on the model store filesystem ([#89](https://github.com/kindlingai/model-loader/issues/89)) ([92de8f4](https://github.com/kindlingai/model-loader/commit/92de8f4247e3d545fa8e96d9b30220372fa0c461))

## [0.3.0](https://github.com/kindlingai/model-loader/compare/v0.2.2...v0.3.0) (2026-12-12)


### Features

* add read-only seed stores and refresh fleet sources and catalogs ([#87](https://github.com/kindlingai/model-loader/issues/87)) ([e6dba62](https://github.com/kindlingai/model-loader/commit/e6dba62ece97b3a80d9f5298d795de60b9cec089))

## [0.2.2](https://github.com/kindlingai/model-loader/compare/v0.2.1...v0.2.2) (2026-12-12)


### Features

* **windows:** allocated size, filesystem size and hole punching on NTFS ([#79](https://github.com/kindlingai/model-loader/issues/79)) ([f4f5666](https://github.com/kindlingai/model-loader/commit/f4f56667f615d3da960c59a3fffb6379d21dbb4f))
* **windows:** gate the unix-socket local API ([#75](https://github.com/kindlingai/model-loader/issues/75)) ([dce3bf2](https://github.com/kindlingai/model-loader/commit/dce3bf2f05fd44c4c96030a7f1c5f3eb792102c2))
* **windows:** gate unix socket options in the TCP listeners ([#76](https://github.com/kindlingai/model-loader/issues/76)) ([c997c8a](https://github.com/kindlingai/model-loader/commit/c997c8af1aafa92386915256c2f5294c899b7a73))
* **windows:** positional file I/O shim and mode gates in the store ([#77](https://github.com/kindlingai/model-loader/issues/77)) ([fb0abf2](https://github.com/kindlingai/model-loader/commit/fb0abf2b0909b82f4e7be1b076b74ebd45040e83))
* **windows:** process entry and windows-sys dependency ([#74](https://github.com/kindlingai/model-loader/issues/74)) ([6060c34](https://github.com/kindlingai/model-loader/commit/6060c34a423349dc544987e9ba7f5d39ca031e11))


### Bug Fixes

* **windows:** FileAt::read_exact_at is test-only on Windows ([#80](https://github.com/kindlingai/model-loader/issues/80)) ([e39bf7f](https://github.com/kindlingai/model-loader/commit/e39bf7fce09503c499d6035a94520e2d26dc7b96))
* **windows:** mark store files sparse so the disk budget counts only fetched bytes ([#82](https://github.com/kindlingai/model-loader/issues/82)) ([246abf0](https://github.com/kindlingai/model-loader/commit/246abf0bf1e1421548819971036054c703879206))

## [0.2.1](https://github.com/kindlingai/model-loader/compare/v0.2.0...v0.2.1) (2026-12-10)


### Features

* **server:** Hugging Face-compatible resolve route ([#71](https://github.com/kindlingai/model-loader/issues/71)) ([a3492e7](https://github.com/kindlingai/model-loader/commit/a3492e7ff07f4a59b0d73dbd76c61db2f6d125e6))
* **source:** add Hugging Face passthrough fetch ([#70](https://github.com/kindlingai/model-loader/issues/70)) ([0563e19](https://github.com/kindlingai/model-loader/commit/0563e197269fbd7e3bf39bd9cbb286dc557e250c))

## [0.2.0](https://github.com/kindlingai/model-loader/compare/v0.1.13...v0.2.0) (2026-12-10)


### ⚠ BREAKING CHANGES

* replace the Go model-loader with the Rust port ([#67](https://github.com/kindlingai/model-loader/issues/67))

### Features

* replace the Go model-loader with the Rust port ([#67](https://github.com/kindlingai/model-loader/issues/67)) ([5d0fdb7](https://github.com/kindlingai/model-loader/commit/5d0fdb7e50b637c36d615cc097bb72c414445774))

## [0.1.13](https://github.com/kindlingai/model-loader/compare/v0.1.12...v0.1.13) (2026-12-03)


### Features

* **transfer:** opt-in node-wide caps on origin and peer read rates ([#65](https://github.com/kindlingai/model-loader/issues/65)) ([b90cd2c](https://github.com/kindlingai/model-loader/commit/b90cd2cf900807125635ea8a8214ce62dc84bb3d))

## [0.1.12](https://github.com/kindlingai/model-loader/compare/v0.1.11...v0.1.12) (2026-12-03)


### Bug Fixes

* **transfer:** bound the reorder buffer and fetch a file in order ([#63](https://github.com/kindlingai/model-loader/issues/63)) ([660fc5f](https://github.com/kindlingai/model-loader/commit/660fc5fd25adaff44dce72f33f2849122dacbc8f))

## [0.1.11](https://github.com/kindlingai/model-loader/compare/v0.1.10...v0.1.11) (2026-11-30)


### Features

* serve another node's segments through a node that reaches it on a faster link ([#48](https://github.com/kindlingai/model-loader/issues/48)) ([#51](https://github.com/kindlingai/model-loader/issues/51)) ([7b9a423](https://github.com/kindlingai/model-loader/commit/7b9a4232d40bda2bc1f61d37c619025ce48fe5a0))


### Bug Fixes

* drop connections to a peer that went away and refetch from the current sources ([#60](https://github.com/kindlingai/model-loader/issues/60)) ([07a6492](https://github.com/kindlingai/model-loader/commit/07a649232c012cbc5354b5f09acec05bd57e81ca))
* fetch a request's files ahead of the selection's, even mid-pass ([#61](https://github.com/kindlingai/model-loader/issues/61)) ([0e9e112](https://github.com/kindlingai/model-loader/commit/0e9e1121a9f118dafac8bea681e5bc995931d0ed))
* hash in file order as segments stream in ([#52](https://github.com/kindlingai/model-loader/issues/52)) ([#53](https://github.com/kindlingai/model-loader/issues/53)) ([e6a3958](https://github.com/kindlingai/model-loader/commit/e6a39583ef615ce7f23cfdda9de77dee7749c5d1))
