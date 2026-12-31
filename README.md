# ThingsPanel Tasmota connector | 1.0.0 candidate

Read-only southbound service-go / SDK v1.1.0. Distinct from generic MQTT mapping: discovers device identities from source protocol and reconciles bindings. No production or real hardware validation.

## Supported profile
Default Tasmota native discovery tasmota/discovery/<MAC>/config (t, ft), tele/<topic>/SENSOR and STATE. For default FullTopic %prefix%/%topic%/ set topic_prefix=tasmota; use a dedicated per-tenant broker with ACL allowing only these discovery and telemetry topics. Also supports an authorized prefix with matching custom FullTopic and explicit upstream bridge rewriting discovery into that scope. Discovery may show retained identity configuration with no current values. Bound devices in the 1.0.1 candidate subscribe continuously; only non-retained fresh SENSOR/STATE is observed. No commands. No need to shorten the device TelePeriod.

Sources: [Tasmota documentation](https://tasmota.github.io/docs/MQTT/); independently implemented protocol parsing, no upstream addon source copied.

## Configuration and installation
Use manifest and candidate catalog entry. The GHCR reference is intended, not verified; catalog image ID placeholder requires actual local inspect. Official signed catalog independent. Operator sets MQTT_SOURCE_BROKER to approved broker (tcp://host:1883 on isolated private net or ssl://host:8883, certificate verified) and MQTT_SOURCE_ALLOWED_PREFIXES to comma-separated exact prefixes. Tenant sets topic_prefix, MQTT username/password (private restricted read-only source credentials), sample_seconds 4–120 default 15. The source broker is operator-owned; tenant cannot select arbitrary endpoint. Require tenant-separated broker or ACL and separate connector instance/networks; global prefix list alone is not tenant security. Do not expose any source broker anonymously. Fixture is loopback-only. Platform supplies CONNECTOR_SERVICE_IDENTIFIER=tasmota, CONNECTOR_INSTANCE_ID, managed token, backend address and TP_MQTT_BROKER. Source and platform credentials remain separate. Use health /health (9001), then service access → discover → bind to a read-only model.

Fields are named p_ plus lowercase UTF-8 hex path, preserving original path without key collisions; e.g. p_74656d70657261747572655f43 = temperature_C. Discovery AdditionalInfo previews actual values. On no fresh data in window, offline status is sent, never synthetic zeros. For Homie retained data timestamp is receipt only. The bounded snapshot implementation should be considered preview for slow/bursty devices until continuous ingestion is validated.

## Validation
Run go test ./..., go test -race ./..., go vet ./..., go mod verify. Tests include synthetic MQTT source through actual isolated broker, SDK handler discovery and add/delete, and downstream MQTT telemetry with platform-device token. No live ThingsPanel v1.4.10, signed catalog, hardware, or production access. See TEST_REPORT.md for results.

## License
First-party connector code Apache-2.0; retained independent dependencies under their own licenses, see NOTICE. SDK distribution authorized separately for these builds. No original WebThings MPL code copied.

## 1.0.1 候选：连续订阅与慢周期设备（未正式发布）
Tasmota 官方 MQTT 文档（https://tasmota.github.io/docs/MQTT/）默认 TelePeriod 为300秒，因此旧的15秒独立采集容易漏报。新候选使用授权接入点的持续订阅，不再要求缩短设备自身周期。默认无新有效数据660秒后离线，可设 `offline_after_seconds`（30–86400秒，建议至少覆盖两个实际Telemetry周期加余量）。`sample_seconds`仍仅用于发现，不是运行时采集周期。旧绑定设备ID及遥测字段名保持；只读，无发送cmnd指令。发现依赖固件已发布的 discovery config；首次可能只有设备身份、没有测量值。遥测只接受非 retained 的有效 SENSOR/STATE，不把旧值或无数据填0。发现映射冲突、更新或撤销后拒绝旧队列值。
管理员在安装配置中填专用来源 MQTT Broker 及精确允许前缀，租户配置自己的只读用户名/密码和 topic_prefix，默认 Tasmota 使用 tasmota/discovery/+/config 与 tele/+/SENSOR、tele/+/STATE。必须为每个租户使用单独的来源broker或严格ACL及隔离实例，避免跨客户 topic/设备身份混用。现有 topic MAC身份保留；仅后端权威 tenant_id/access_id 和精确源凭据相同可共享订阅，缺权威域时不共享。HTTPS/TLS证书不绕过。实际固件、正式签名、正式新版镜像仍待验。
