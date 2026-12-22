# Changelog

## [0.2.0](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.8...v0.2.0) (2026-12-22)


### ⚠ BREAKING CHANGES

* **deps:** `serve`, `serve_to` and `DeferredDispatcher` take the types of connectrpc 0.10. Move `connectrpc` and `connectrpc-build` to 0.10 and generate your bindings again.

### Bug Fixes

* **deps:** Require connectrpc 0.10 ([#98](https://github.com/mathematic-inc/connectrpc-tauri/issues/98)) ([40775f2](https://github.com/mathematic-inc/connectrpc-tauri/commit/40775f239f8e40a3e139ec21e433232b07510e47))
* **transport:** Fail a streaming call when its request body throws ([#82](https://github.com/mathematic-inc/connectrpc-tauri/issues/82)) ([581bc2c](https://github.com/mathematic-inc/connectrpc-tauri/commit/581bc2c7be0c052fd3857e724f8da7aafbb39844))

## [0.1.8](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.7...v0.1.8) (2026-11-09)


### Features

* Serve_to answers ipc-connect and the plugin's commands only for the webviews the app names ([#68](https://github.com/mathematic-inc/connectrpc-tauri/issues/68)) ([f9b2cc6](https://github.com/mathematic-inc/connectrpc-tauri/commit/f9b2cc60c203a005a917a5e857a1ebcb63f62b0f))

## [0.1.7](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.6...v0.1.7) (2026-11-07)


### Bug Fixes

* **deps:** Update dependencies across the stack ([#65](https://github.com/mathematic-inc/connectrpc-tauri/issues/65)) ([f175122](https://github.com/mathematic-inc/connectrpc-tauri/commit/f17512252ab0a7d109b6d3c15ac251f47c8ec7ff))

## [0.1.6](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.5...v0.1.6) (2026-10-14)


### Bug Fixes

* Answer ipc-connect only from the app's own pages ([#42](https://github.com/mathematic-inc/connectrpc-tauri/issues/42)) ([6ac98dc](https://github.com/mathematic-inc/connectrpc-tauri/commit/6ac98dc0cd42084966b50c9a2611875b78101500))

## [0.1.5](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.4...v0.1.5) (2026-10-13)


### Bug Fixes

* Build without protoc ([#40](https://github.com/mathematic-inc/connectrpc-tauri/issues/40)) ([ca866bd](https://github.com/mathematic-inc/connectrpc-tauri/commit/ca866bd6ce308812340cd7e7a406a0ad61bb0480))

## [0.1.4](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.3...v0.1.4) (2026-09-01)


### Bug Fixes

* **deps:** Publish connectrpc 0.9 requirements ([#16](https://github.com/mathematic-inc/connectrpc-tauri/issues/16)) ([33ff6b0](https://github.com/mathematic-inc/connectrpc-tauri/commit/33ff6b04cc203fc6d5a5ecea5d64dcb9e97a49f4))

## [0.1.3](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.2...v0.1.3) (2026-08-23)


### Features

* Support deferred dispatcher setup ([#5](https://github.com/mathematic-inc/connectrpc-tauri/issues/5)) ([852897b](https://github.com/mathematic-inc/connectrpc-tauri/commit/852897bbc0e30060c972f679834c14bbde777c0c))

## [0.1.2](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.1...v0.1.2) (2026-08-18)


### Features

* Serve unary calls over a custom URI scheme ([b6e38cc](https://github.com/mathematic-inc/connectrpc-tauri/commit/b6e38cc1381683aaba1e3fa9779b51b026eb0f11))

## [0.1.1](https://github.com/mathematic-inc/connectrpc-tauri/compare/v0.1.0...v0.1.1) (2026-08-18)


### Performance Improvements

* Coalesce streamed request chunks into one send ([76ec35e](https://github.com/mathematic-inc/connectrpc-tauri/commit/76ec35ec90650221e28284cdd62dcfde96b4bb58))

## 0.1.0 (2026-08-18)


### Features

* Connectrpc transport over tauri ipc ([a82849f](https://github.com/mathematic-inc/connectrpc-tauri/commit/a82849ff0f9e718afdf672dcddf9aa117519bc86))


### Bug Fixes

* Unblock release pull requests in hk and release-please ([7dbac9f](https://github.com/mathematic-inc/connectrpc-tauri/commit/7dbac9ff971c975851588ef2fd2c8dc48edd21a0))
