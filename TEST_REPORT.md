# Local verification, 2026-12-28

- Go 1.24.5; SDK v1.1.0.
- go test ./... PASS (parser, embedded loopback broker; binding and telemetry; unsubscribe/delete; unauthorized prefix rejected).
- go test -race ./... PASS, including SDK HTTP health and config form.
- go vet ./... PASS; go mod verify PASS.
- linux/amd64 binary built and observed under /tmp; linux/arm64 cross-build passed.
- Docker daemon unavailable: Dockerfile prepared, actual registry digest not yet verified.
- No physical sensors, real ThingsPanel v1.4.10 or production tests performed. Labels and source are limited preview.

Binary SHA256:
```
1c60eda6475ed24eddf17b10ed1b5c0a48ece33cb3102889699a93d917533df1  tasmota-amd64
13a93de26d47422241d3df1c357bbc07657e81ebd5d7963767c958c9f31f3d77  tasmota-arm64
```
