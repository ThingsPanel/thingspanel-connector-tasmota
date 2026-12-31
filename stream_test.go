package main

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

func TestTasmotaIdentityFence(t *testing.T) {
	t.Setenv("MQTT_SOURCE_ALLOWED_PREFIXES", "tasmota,authorized")
	cfg := map[string]any{"topic_prefix": "tasmota", "remote_id": "AB12", "device_number": deviceNumber("tasmota/AB12"), "mqtt_username": "user", "mqtt_password": "synthetic"}
	if !authorizedIdentity(cfg) || deadline(cfg) != 660*time.Second {
		t.Fatal("legacy identity/default offline duration changed")
	}
	same := scopedConfig(cfg, "[\"tenant-a\",\"access-a\"]")
	if streamKey("one", same) != streamKey("two", same) || streamKey("one", same) == streamKey("one", scopedConfig(cfg, "[\"tenant-b\",\"access-a\"]")) || streamKey("one", cfg) == streamKey("two", cfg) {
		t.Fatal("scope merged incorrectly")
	}
	evil := clone(cfg)
	evil[streamScopeField] = "forged"
	if value(scopedConfig(evil, ""), streamScopeField) != "" {
		t.Fatal("accepted callback scope")
	}
	wrong := clone(cfg)
	wrong["device_number"] = "wrong"
	if authorizedIdentity(wrong) {
		t.Fatal("wrong legacy external ID accepted")
	}
	inv := &tasmotaInventory{byID: map[string]string{}, active: true}
	now := time.Now()
	conf := func(mac, topic string) frame {
		return frame{"tasmota/discovery/" + mac + "/config", []byte(fmt.Sprintf(`{"t":%q,"ft":"%%prefix%%/%%topic%%/"}`, topic)), true}
	}
	val := func(topic string, retain bool) frame {
		return frame{topic, []byte(`{"Power":0,"Active":false}`), retain}
	}
	if _, ok := inv.ingest("tasmota", val("tele/light/SENSOR", false), now); ok {
		t.Fatal("pre-discovery read")
	}
	inv.ingest("tasmota", conf("AB12", "light"), now)
	if _, ok := inv.ingest("tasmota", val("tele/light/SENSOR", true), now); ok {
		t.Fatal("retained sample")
	}
	if r, ok := inv.ingest("tasmota", val("tele/light/SENSOR", false), now); !ok || r.d.ID != "AB12" || r.d.Data[fieldName("Power")] != float64(0) || r.d.Data[fieldName("Active")] != false {
		t.Fatalf("bad legitimate sample %+v %v", r, ok)
	}
	queued, ok := inv.ingest("tasmota", val("tele/light/SENSOR", false), now)
	if !ok {
		t.Fatal("queue")
	}
	queued.inventory = inv
	inv.ingest("tasmota", conf("CD34", "light"), now)
	if d, _ := freshData([]receivedFrame{queued}, "AB12", now.Add(-time.Second), now, time.Minute); len(d) != 0 {
		t.Fatal("queued sample crossed inventory change")
	}

	if _, ok := inv.ingest("tasmota", val("tele/light/SENSOR", false), now); ok {
		t.Fatal("ambiguous topic")
	}
	inv.ingest("tasmota", frame{"tasmota/discovery/CD34/config", nil, true}, now)
	if _, ok := inv.ingest("tasmota", val("foreign/tele/light/SENSOR", false), now); ok {
		t.Fatal("unapproved scope")
	}
	if _, ok := inv.ingest("tasmota", val("tele/light/SENSOR", false), now); !ok {
		t.Fatal("recovery failed")
	}
	rows := parseFrames("tasmota", []frame{conf("AB12", "light"), val("tele/light/SENSOR", false), conf("AB12", "new")})
	if len(rows) != 1 || rows[0].ID != "AB12" || len(rows[0].Data) != 0 {
		t.Fatal("old samples attributed after topic change", rows)
	}
}

func TestSlowTasmotaTelemetry(t *testing.T) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := l.Addr().String()
	l.Close()
	b := broker.New(nil)
	if e = b.AddHook(new(auth.AllowHook), nil); e != nil {
		t.Fatal(e)
	}
	if e = b.AddListener(listeners.NewTCP(listeners.Config{ID: "slow", Address: addr})); e != nil {
		t.Fatal(e)
	}
	if e = b.Serve(); e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	uri := "tcp://" + addr
	t.Setenv("MQTT_SOURCE_BROKER", uri)
	t.Setenv("MQTT_SOURCE_ALLOWED_PREFIXES", "tasmota")
	p := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(uri).SetClientID("slow-fixture"))
	if tok := p.Connect(); !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("fixture connect")
	}
	defer p.Disconnect(0)
	type event struct{ topic, payload string }
	got := make(chan event, 50)
	if tok := p.SubscribeMultiple(map[string]byte{"devices/telemetry": 1, "devices/status/slow-id": 1}, func(_ mqtt.Client, m mqtt.Message) { got <- event{m.Topic(), string(m.Payload())} }); !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("fixture subscribe")
	}
	pub := func(topic, body string, retain bool) {
		if tok := p.Publish(topic, 1, retain, body); !tok.WaitTimeout(time.Second) || tok.Error() != nil {
			t.Fatal("publish")
		}
	}
	pub("tasmota/discovery/AB12/config", `{"t":"lamp","ft":"%prefix%/%topic%/"}`, true)
	pub("tele/lamp/SENSOR", `{"Temperature":99}`, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newHandler(sdk.ConnectorInfo{MQTTBroker: uri})
	cfg := map[string]any{"topic_prefix": "tasmota", "remote_id": "AB12", "device_number": deviceNumber("tasmota/AB12"), "sample_seconds": float64(4), "offline_after_seconds": float64(30)}
	if e = h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: "slow-id", DeviceConfig: cfg, AccessToken: "synthetic"}); e != nil {
		t.Fatal(e)
	}
	go h.runTelemetry(ctx)
	quiet := func(d time.Duration) {
		select {
		case ev := <-got:
			t.Fatalf("unexpected event %+v", ev)
		case <-time.After(d):
		}
	}
	check := func(n float64) {
		timer := time.After(6 * time.Second)
		read, status := false, false
		for !read || !status {
			select {
			case ev := <-got:
				if ev.topic == "devices/telemetry" {
					d := jsonMap([]byte(ev.payload))
					if d[fieldName("Temperature")] != n || d["observed_at"] == nil {
						t.Fatal(d)
					}
					read = true
				} else if ev.topic == "devices/status/slow-id" && ev.payload == "1" {
					status = true
				} else {
					t.Fatal(ev)
				}
			case <-timer:
				t.Fatal("missing fresh event")
			}
		}
	}
	quiet(2 * time.Second)
	pub("tele/lamp/SENSOR", `{"Temperature":0}`, false)
	check(0)
	quiet(6 * time.Second) // Longer than old four-second window; no false offline or history replay.
	pub("foreign/tele/lamp/SENSOR", `{"Temperature":99}`, false)
	pub("tasmota/discovery/CD34/config", `{"t":"lamp","ft":"%prefix%/%topic%/"}`, true)
	time.Sleep(400 * time.Millisecond)
	pub("tele/lamp/SENSOR", `{"Temperature":98}`, false)
	quiet(2 * time.Second)
	pub("tasmota/discovery/CD34/config", "", true)
	time.Sleep(400 * time.Millisecond)
	pub("tele/lamp/SENSOR", `{"Temperature":37}`, false)
	check(37)
	select {
	case ev := <-got:
		if ev.topic != "devices/status/slow-id" || ev.payload != "0" {
			t.Fatal(ev)
		}
	case <-time.After(34 * time.Second):
		t.Fatal("missing real deadline")
	}
	quiet(time.Second)
	pub("tele/lamp/SENSOR", `{"Temperature":42}`, false)
	check(42)
	if e = h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: "slow-id"}); e != nil {
		t.Fatal(e)
	}
	pub("tele/lamp/SENSOR", `{"Temperature":43}`, false)
	quiet(3 * time.Second)
}
