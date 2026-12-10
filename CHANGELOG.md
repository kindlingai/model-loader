# Changelog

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
