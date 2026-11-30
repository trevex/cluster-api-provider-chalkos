# Changelog

## [0.6.1](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.6.0...v0.6.1) (2026-11-30)


### Bug Fixes

* list the 0.6 release series so clusterctl can install 0.6 releases ([#23](https://github.com/trevex/cluster-api-provider-chalkos/issues/23)) ([3c2aadb](https://github.com/trevex/cluster-api-provider-chalkos/commit/3c2aadb5a3afbe73a235cb44997df5fd4876b630))

## [0.6.0](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.5.0...v0.6.0) (2026-11-30)


### Features

* **controlplane:** renew the workers' node certificates from the control plane ([#20](https://github.com/trevex/cluster-api-provider-chalkos/issues/20)) ([8f17a59](https://github.com/trevex/cluster-api-provider-chalkos/commit/8f17a592e48923d1d80383cb03656358ccf32e7f))

## [0.5.0](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.4.0...v0.5.0) (2026-11-29)


### Features

* **controlplane:** rotate the cluster's CAs and keys from spec.rotations and before they expire ([#18](https://github.com/trevex/cluster-api-provider-chalkos/issues/18)) ([1569879](https://github.com/trevex/cluster-api-provider-chalkos/commit/156987934516dbbb030554cfe0aa7a5e66e550c2))

## [0.4.0](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.3.1...v0.4.0) (2026-11-29)


### Features

* remediate unhealthy control-plane Machines and report their health as KubeadmControlPlane does ([#16](https://github.com/trevex/cluster-api-provider-chalkos/issues/16)) ([7221953](https://github.com/trevex/cluster-api-provider-chalkos/commit/7221953bab2443f4b1a7df5a81313b6956f3352f))

## [0.3.1](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.3.0...v0.3.1) (2026-11-28)


### Bug Fixes

* recover stuck rolls and remove an unhealthy voter of the Machine being deleted ([#14](https://github.com/trevex/cluster-api-provider-chalkos/issues/14)) ([40599d3](https://github.com/trevex/cluster-api-provider-chalkos/commit/40599d3e0e4f44b2ae1230f05112a40f3c26f3c6))

## [0.3.0](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.2.0...v0.3.0) (2026-11-28)


### Features

* roll the control plane on spec changes and hold workers on version skew ([#12](https://github.com/trevex/cluster-api-provider-chalkos/issues/12)) ([4b4ad11](https://github.com/trevex/cluster-api-provider-chalkos/commit/4b4ad11d40d746598d414b20fc29bf5266d2183d))

## [0.2.0](https://github.com/trevex/cluster-api-provider-chalkos/compare/v0.1.0...v0.2.0) (2026-11-28)


### Features

* remove Machines through a pre-terminate hook and scale the control plane down ([#9](https://github.com/trevex/cluster-api-provider-chalkos/issues/9)) ([df6a1ce](https://github.com/trevex/cluster-api-provider-chalkos/commit/df6a1ce4a73575bfc156c76a2a526b6a4e76c32e))

## 0.1.0 (2026-11-27)


### Features

* **lab:** run released chalkos and provider images by default ([#6](https://github.com/trevex/cluster-api-provider-chalkos/issues/6)) ([48c5f38](https://github.com/trevex/cluster-api-provider-chalkos/commit/48c5f38ea2817774312a1f7b4dc966b866522381))
