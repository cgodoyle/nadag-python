# Changelog

All notable changes to this project will be documented in this file.

<!-- version list -->

## v0.4.2 (2026-12-21)

### Bug Fixes

- Normalize rock quality across method outputs
  ([`76fe5b3`](https://github.com/cgodoyle/nadag-python/commit/76fe5b327f8068026e309d1e2a773834493ee398))


## v0.4.1 (2026-08-07)

### Bug Fixes

- Deduplicate features from segmented bbox queries
  ([`569a29b`](https://github.com/cgodoyle/nadag-python/commit/569a29b764c739406d778db5dcfc93b3a993ba1f))

### Documentation

- Clarify sounding coordinate provenance
  ([`b7dbda1`](https://github.com/cgodoyle/nadag-python/commit/b7dbda1913b876f5b63b87c0ad474b2f246f7846))


## v0.4.0 (2026-07-31)

### Features

- Add metadata-only bounds fetch
  ([`b0d4dd5`](https://github.com/cgodoyle/nadag-python/commit/b0d4dd57ed5a0f923cac2fc595d3a167723b760f))


## v0.3.0 (2026-07-31)

### Features

- Add per-call timeout and retry controls
  ([`f2c5706`](https://github.com/cgodoyle/nadag-python/commit/f2c57062b4e62788069b35f6efa5ae2f1808d3e6))


## v0.2.3 (2026-07-30)

### Bug Fixes

- Deduplicate repeated TOT method observations
  ([`f234a2f`](https://github.com/cgodoyle/nadag-python/commit/f234a2f1a7eaf1a7ce3eea5a662ac99d05ca6e8f))


## v0.2.2 (2026-07-30)

### Bug Fixes

- Flag synthesized empty soundings
  ([`9177e34`](https://github.com/cgodoyle/nadag-python/commit/9177e34455342d57afcc1ae93f001aed2a851624))


## v0.2.1 (2026-07-10)

### Bug Fixes

- Add legacy z alias to samples dataframe
  ([`4a9dd44`](https://github.com/cgodoyle/nadag-python/commit/4a9dd443460c213176f2e7b1444f401ae6891d2e))


## v0.2.0 (2026-06-22)

### Features

- Enhance argument parsing in example_script and update location_id field names due to new change in
  API
  ([`f352242`](https://github.com/cgodoyle/nadag-python/commit/f35224260cfe448c36a490c3db49736d8de5da99))


## v0.1.1 (2026-05-20)

### Bug Fixes

- Correct prøveseriedel field name to match updated API
  ([`a5569cd`](https://github.com/cgodoyle/nadag-python/commit/a5569cd6f369a704082dfffa449d617f76327dce))

### Refactoring

- **audit**: Improve severity for indexed fields and group nested fields in report
  ([`72bd034`](https://github.com/cgodoyle/nadag-python/commit/72bd034640e388f88d576247a9a927634c831f3c))


## v0.1.0 (2026-04-28)

### Bug Fixes

- **models**: Correct harPrøveseriedel typo and add robust nested key extraction for sample hrefs
  ([`008849c`](https://github.com/cgodoyle/nadag-python/commit/008849c898083de750ee6444644cf72a51fcd53a))

- **robustness**: Replace fragile dict/index access with safe helpers across pipeline
  ([`7717787`](https://github.com/cgodoyle/nadag-python/commit/77177874f6be386b563274d5c3ffe5f02401e096))

### Features

- **audit**: Add API schema audit tool to detect field mismatches against live NADAG API
  ([`b594a56`](https://github.com/cgodoyle/nadag-python/commit/b594a56a9969c7dcb2a4ec9b1659b6e3a22c0f10))

### Refactoring

- Move shared type aliases to types.py to break circular import between data_models and utils
  ([`9a70385`](https://github.com/cgodoyle/nadag-python/commit/9a703851b1676cea921f4a257a6e404ce1285adf))


## v0.0.0 (2026-04-27)
