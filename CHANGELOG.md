# Changelog

## [1.6.0](https://github.com/PrivateAIM/node-storage-service/compare/v1.5.0...v1.6.0) (2026-12-22)


### Features

* cleanup routine ([#259](https://github.com/PrivateAIM/node-storage-service/issues/259)) ([796884d](https://github.com/PrivateAIM/node-storage-service/commit/796884da2d049db1c7cf812ffe7660fa46bd1459))
* let the project metadata endpoint accept multiple project ids and return metadata for all available projects if no project ids are specified ([d03df5b](https://github.com/PrivateAIM/node-storage-service/commit/d03df5b824bf26c720cbbdf4f531cd402ce6d019))


### Documentation

* update coverage badge ([6d48ca5](https://github.com/PrivateAIM/node-storage-service/commit/6d48ca55c66d4d8d48b94cc3260b30b1136404a1))

## [1.5.0](https://github.com/PrivateAIM/node-storage-service/compare/v1.4.0...v1.5.0) (2026-12-17)


### Features

* generic s3 error handling ([#246](https://github.com/PrivateAIM/node-storage-service/issues/246)) ([f80670b](https://github.com/PrivateAIM/node-storage-service/commit/f80670bd3fac7c2cd207bf8ac516649ef2bf86a6))
* new endpoint GET `/local?project_id={project_id}` to retrieve metadata for a specified project ([#247](https://github.com/PrivateAIM/node-storage-service/issues/247)) ([cbfd645](https://github.com/PrivateAIM/node-storage-service/commit/cbfd645d101cac7711b8dec948b25545085a54cb))


### Bug Fixes

* apply proxy and extra CA settings to JWKS requests ([#251](https://github.com/PrivateAIM/node-storage-service/issues/251)) ([6a0f672](https://github.com/PrivateAIM/node-storage-service/commit/6a0f6724e59af9fa4ccfc373278beff548926198))
