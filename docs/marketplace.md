# Resource Center candidate
- plugin_id: tasmota
- version: 1.0.1 (review candidate, not published)
- platform: ThingsPanel service-access SDK v1.1.0
- architecture: linux/amd64, linux/arm64 (build gate)
- intended repository: https://github.com/ThingsPanel/thingspanel-connector-tasmota
- image: requires actual registry digest prior to submission
- license: Apache-2.0 first-party; independent dependency notices retained
- scope: read-only continuous MQTT, no commands. See README for setup, stable identity, 660-second default data expiry and dedicated source broker/prefix ACL; real device and official signed install pending
