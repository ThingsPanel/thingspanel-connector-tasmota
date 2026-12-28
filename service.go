package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"math"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const sourceKind = "tasmota"

type frame struct {
	topic    string
	payload  []byte
	retained bool
}
type remoteDevice struct {
	ID, Name string
	Data     map[string]any
}

var segment = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var topicRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}(/[A-Za-z0-9_-]{1,64}){0,5}$`)

func value(m map[string]any, k string) string { s, _ := m[k].(string); return strings.TrimSpace(s) }
func marshal(v any) string                    { b, _ := json.Marshal(v); return string(b) }
func clone(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = v
	}
	return out
}
func deviceNumber(id string) string {
	s := sha256.Sum256([]byte(id))
	return sourceKind + "-" + hex.EncodeToString(s[:12])
}
func validScope(cfg map[string]any) (string, error) {
	prefix := value(cfg, "topic_prefix")
	if !topicRE.MatchString(prefix) {
		return "", fmt.Errorf("invalid topic prefix")
	}
	allowed := strings.Split(os.Getenv("MQTT_SOURCE_ALLOWED_PREFIXES"), ",")
	for _, p := range allowed {
		if prefix == strings.TrimSpace(p) {
			return prefix, nil
		}
	}
	return "", fmt.Errorf("topic prefix not operator-authorized")
}
func jsonMap(b []byte) map[string]any {
	if len(b) > 65536 {
		return nil
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return nil
	}
	return m
}
func scalar(v any) bool {
	switch x := v.(type) {
	case bool:
		return true
	case string:
		return len(x) <= 256
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	}
	return false
}
func fieldName(s string) string { return "p_" + hex.EncodeToString([]byte(s)) }
func put(m map[string]any, k string, v any) {
	if scalar(v) && len(k) <= 40 && len(m) < 128 {
		m[fieldName(k)] = v
	}
}
func flatten(m map[string]any, prefix string, x map[string]any, depth int) {
	if depth > 2 {
		return
	}
	for k, v := range x {
		if !segment.MatchString(k) || k == "Time" {
			continue
		}
		n := prefix + k
		if z, ok := v.(map[string]any); ok {
			flatten(m, n+"/", z, depth+1)
		} else {
			put(m, n, v)
		}
	}
}
func parseFrames(prefix string, frames []frame) []remoteDevice {
	devices := map[string]*remoteDevice{}
	ensure := func(id, name string) *remoteDevice {
		if devices[id] == nil && len(devices) < 256 {
			devices[id] = &remoteDevice{ID: id, Name: name, Data: map[string]any{}}
		}
		return devices[id]
	}
	switch sourceKind {
	case "tasmota":
		// Tasmota native discovery uses prefix/discovery/<MAC>/config; config.t and config.ft describe device topic and FullTopic.
		configs := map[string]string{}
		names := map[string]string{}
		for _, f := range frames {
			parts := strings.Split(strings.TrimPrefix(f.topic, prefix+"/"), "/")
			if len(parts) != 3 || parts[0] != "discovery" || parts[2] != "config" || !segment.MatchString(parts[1]) {
				continue
			}
			m := jsonMap(f.payload)
			t, _ := m["t"].(string)
			ft, _ := m["ft"].(string)
			if !segment.MatchString(t) || (ft != prefix+"/%prefix%/%topic%/" && !(prefix == "tasmota" && ft == "%prefix%/%topic%/")) {
				continue
			}
			if prev, exists := configs[t]; exists && prev != parts[1] {
				configs[t] = ""
				continue
			}
			configs[t] = parts[1]
			names[t] = t
		}
		for t, id := range configs {
			if id != "" {
				ensure(id, names[t])
			}
		}
		for _, f := range frames {
			p := strings.Split(strings.TrimPrefix(f.topic, prefix+"/"), "/")
			if !strings.HasPrefix(f.topic, prefix+"/") && !(prefix == "tasmota" && strings.HasPrefix(f.topic, "tele/")) {
				continue
			}
			if len(p) != 3 || p[0] != "tele" || (p[2] != "SENSOR" && p[2] != "STATE") {
				continue
			}
			id := configs[p[1]]
			if id == "" || f.retained {
				continue
			}
			if d := devices[id]; d != nil {
				flatten(d.Data, "", jsonMap(f.payload), 0)
			}
		}
	case "mqtt-homie":
		type node struct {
			name, state, version string
			props                map[string]string
			values               map[string]string
		}
		ns := map[string]*node{}
		for _, f := range frames {
			p := strings.Split(strings.TrimPrefix(f.topic, prefix+"/"), "/")
			if len(p) < 2 || !segment.MatchString(p[0]) || len(f.payload) > 1024 {
				continue
			}
			n := ns[p[0]]
			if n == nil {
				if len(ns) >= 256 {
					continue
				}
				n = &node{props: map[string]string{}, values: map[string]string{}}
				ns[p[0]] = n
			}
			v := string(f.payload)
			if len(p) == 2 {
				switch p[1] {
				case "$homie":
					n.version = v
				case "$state":
					n.state = v
				case "$name":
					n.name = v
				}
			} else if len(p) >= 3 && segment.MatchString(p[1]) && segment.MatchString(p[2]) {
				key := p[1] + "/" + p[2]
				if len(n.props) >= 128 && n.props[key] == "" {
					continue
				}
				if len(p) == 4 && p[3] == "$datatype" {
					n.props[key] = v
				} else if len(p) == 3 && len(n.values) < 128 {
					n.values[key] = v
				}
			}
		}
		for id, n := range ns {
			if n.version != "4.0.0" || n.state != "ready" {
				continue
			}
			d := ensure(id, id)
			if d == nil {
				continue
			}
			for k, typ := range n.props {
				v, ok := n.values[k]
				if !ok {
					continue
				}
				switch typ {
				case "integer":
					if i, e := strconv.ParseInt(v, 10, 53); e == nil {
						put(d.Data, k, float64(i))
					}
				case "float":
					if f, e := strconv.ParseFloat(v, 64); e == nil {
						put(d.Data, k, f)
					}
				case "boolean":
					if v == "true" || v == "false" {
						put(d.Data, k, v == "true")
					}
				case "string", "enum", "color":
					put(d.Data, k, v)
				}
			}
		}
	case "rtl-433":
		for _, f := range frames {
			if f.topic != prefix+"/events" || f.retained {
				continue
			}
			m := jsonMap(f.payload)
			model, _ := m["model"].(string)
			if !segment.MatchString(model) {
				continue
			}
			var ids []string
			for _, k := range []string{"id", "channel"} {
				switch z := m[k].(type) {
				case string:
					if segment.MatchString(z) {
						ids = append(ids, z)
					}
				case float64:
					if z >= 0 && z == math.Trunc(z) && z <= 9007199254740991 {
						ids = append(ids, strconv.FormatFloat(z, 'f', 0, 64))
					}
				}
				if k == "id" && len(ids) == 0 {
					break
				}
			}
			if len(ids) == 0 {
				continue
			}
			id := model + "/" + strings.Join(ids, "/")
			d := ensure(id, id)
			if d == nil {
				continue
			}
			for _, k := range []string{"temperature_C", "humidity", "battery_ok", "pressure_hPa", "rain_mm", "wind_avg_km_h", "wind_max_km_h", "wind_dir_deg", "moisture", "light_lux"} {
				if v, ok := m[k]; ok {
					put(d.Data, k, v)
				}
			}
		}
	}
	out := []remoteDevice{}
	for _, d := range devices {
		if sourceKind != "rtl-433" || len(d.Data) > 0 {
			out = append(out, *d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func window(cfg map[string]any) time.Duration {
	n, ok := cfg["sample_seconds"].(float64)
	if !ok || n < 4 || n > 120 || n != math.Trunc(n) {
		return 15 * time.Second
	}
	return time.Duration(n) * time.Second
}
func collect(ctx context.Context, cfg map[string]any) ([]remoteDevice, error) {
	prefix, e := validScope(cfg)
	if e != nil {
		return nil, e
	}
	broker := os.Getenv("MQTT_SOURCE_BROKER")
	u, e := url.Parse(broker)
	if e != nil || u.Host == "" || (u.Scheme != "tcp" && u.Scheme != "ssl") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("operator source broker invalid")
	}
	opts := mqtt.NewClientOptions().AddBroker(broker).SetClientID(fmt.Sprintf("tp-%s-%d", sourceKind, time.Now().UnixNano())).SetUsername(value(cfg, "mqtt_username")).SetPassword(value(cfg, "mqtt_password")).SetConnectTimeout(3 * time.Second).SetAutoReconnect(false).SetCleanSession(true)
	c := mqtt.NewClient(opts)
	tok := c.Connect()
	if !tok.WaitTimeout(4*time.Second) || tok.Error() != nil {
		return nil, fmt.Errorf("source MQTT connect failed")
	}
	defer c.Disconnect(0)
	var mu sync.Mutex
	frames := []frame{}
	topic := prefix + "/#"
	if sourceKind == "rtl-433" {
		topic = prefix + "/events"
	}
	callback := func(_ mqtt.Client, m mqtt.Message) {
		mu.Lock()
		defer mu.Unlock()
		if len(frames) < 1024 && len(m.Payload()) <= 65536 {
			frames = append(frames, frame{m.Topic(), append([]byte(nil), m.Payload()...), m.Retained()})
		}
	}
	tok = c.Subscribe(topic, 1, callback)
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		return nil, fmt.Errorf("source MQTT subscribe failed")
	}
	if sourceKind == "tasmota" && prefix == "tasmota" {
		tok = c.Subscribe("tele/+/+", 1, callback)
		if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
			return nil, fmt.Errorf("telemetry subscription failed")
		}
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(window(cfg)):
	}
	mu.Lock()
	defer mu.Unlock()
	return parseFrames(prefix, frames), nil
}

type handler struct {
	info      sdk.ConnectorInfo
	mu        sync.RWMutex
	bound     map[string]map[string]any
	tokens    map[string]string
	clients   map[string]mqtt.Client
	reconcile chan struct{}
}

func newHandler(info sdk.ConnectorInfo) *handler {
	return &handler{info: info, bound: map[string]map[string]any{}, tokens: map[string]string{}, clients: map[string]mqtt.Client{}, reconcile: make(chan struct{}, 1)}
}
func (h *handler) FormConfig(context.Context) (sdk.FormConfig, error) {
	return sdk.FormConfig{Schema: map[string]any{"type": "object", "title": sourceKind + " MQTT 接入", "properties": map[string]any{"topic_prefix": map[string]any{"type": "string", "title": "已授权 MQTT 前缀"}, "mqtt_username": map[string]any{"type": "string", "title": "MQTT 用户名"}, "mqtt_password": map[string]any{"type": "string", "title": "MQTT 密码", "inputType": "password"}, "sample_seconds": map[string]any{"type": "integer", "minimum": 4, "maximum": 120, "default": 15, "title": "采集窗口秒数"}}, "required": []string{"topic_prefix"}}}, nil
}
func (h *handler) FormConfigFor(ctx context.Context, req sdk.FormConfigRequest) (sdk.FormConfig, error) {
	if req.FormType == "CFG" {
		return sdk.FormConfig{Schema: map[string]any{"type": "object", "properties": map[string]any{}}}, nil
	}
	return h.FormConfig(ctx)
}
func (h *handler) RawFormDataFor(_ context.Context, req sdk.FormConfigRequest) (any, bool, error) {
	if req.FormType == "VCRT" {
		return map[string]any{}, true, nil
	}
	return nil, false, nil
}
func (h *handler) ListDevices(ctx context.Context, req sdk.DeviceListRequest) (sdk.DeviceListResponse, error) {
	cfg := jsonMap([]byte(req.Voucher))
	if cfg == nil {
		return sdk.DeviceListResponse{}, fmt.Errorf("invalid voucher")
	}
	items, e := collect(ctx, cfg)
	if e != nil {
		return sdk.DeviceListResponse{}, e
	}
	list := []sdk.DiscoveredDevice{}
	for _, d := range items {
		n := deviceNumber(value(cfg, "topic_prefix") + "/" + d.ID)
		list = append(list, sdk.DiscoveredDevice{DeviceName: d.Name, DeviceNumber: n, Description: sourceKind + " MQTT device", ProtocolConfig: marshal(map[string]any{"remote_id": d.ID, "device_number": n}), AdditionalInfo: marshal(d.Data)})
	}
	p, z := req.Page, req.PageSize
	if p < 1 {
		p = 1
	}
	if z < 1 || z > 100 {
		z = 10
	}
	start := len(list)
	if p <= len(list)/z+1 {
		start = (p - 1) * z
	}
	if start > len(list) {
		start = len(list)
	}
	end := start + z
	if end > len(list) {
		end = len(list)
	}
	return sdk.DeviceListResponse{Total: len(list), List: list[start:end]}, nil
}
func (h *handler) OnDeviceAdd(_ context.Context, r sdk.DeviceAddRequest) error {
	if _, e := validScope(r.DeviceConfig); e != nil {
		return e
	}
	if r.AccessToken == "" || value(r.DeviceConfig, "remote_id") == "" {
		return fmt.Errorf("missing binding identity")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if c := h.clients[r.DeviceID]; c != nil {
		c.Disconnect(0)
		delete(h.clients, r.DeviceID)
	}
	h.bound[r.DeviceID] = clone(r.DeviceConfig)
	h.tokens[r.DeviceID] = r.AccessToken
	return nil
}
func (h *handler) OnConfigUpdate(_ context.Context, r sdk.ConfigUpdateRequest) error {
	if _, e := validScope(r.DeviceConfig); e != nil {
		return e
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.bound[r.DeviceID]; !ok {
		return fmt.Errorf("unknown binding")
	}
	h.bound[r.DeviceID] = clone(r.DeviceConfig)
	return nil
}
func (h *handler) OnDeviceDelete(_ context.Context, r sdk.DeviceDeleteRequest) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.bound, r.DeviceID)
	delete(h.tokens, r.DeviceID)
	if c := h.clients[r.DeviceID]; c != nil {
		c.Disconnect(0)
		delete(h.clients, r.DeviceID)
	}
	return nil
}
func (h *handler) OnEvent(context.Context, sdk.EventNotification) error {
	select {
	case h.reconcile <- struct{}{}:
	default:
	}
	return nil
}
func (h *handler) snapshot() (map[string]map[string]any, map[string]string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	a := map[string]map[string]any{}
	b := map[string]string{}
	for k, m := range h.bound {
		a[k] = clone(m)
		b[k] = h.tokens[k]
	}
	return a, b
}
func (h *handler) boundIDs() map[string]map[string]any { a, _ := h.snapshot(); return a }
func (h *handler) runTelemetry(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	defer func() {
		for id := range h.boundIDs() {
			_ = h.OnDeviceDelete(context.Background(), sdk.DeviceDeleteRequest{DeviceID: id})
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.publishTelemetry(ctx)
		}
	}
}
func (h *handler) publishTelemetry(ctx context.Context) {
	if h.info.MQTTBroker == "" {
		return
	}
	a, b := h.snapshot()
	type result struct {
		d []remoteDevice
		e error
	}
	cache := map[string]result{}
	for id, cfg := range a {
		if ctx.Err() != nil {
			return
		}
		key := marshal(map[string]any{"prefix": value(cfg, "topic_prefix"), "user": value(cfg, "mqtt_username"), "password": value(cfg, "mqtt_password"), "sample_seconds": window(cfg).Seconds()})
		r, ok := cache[key]
		if !ok {
			if len(cache) >= 32 {
				continue
			}
			r.d, r.e = collect(ctx, cfg)
			cache[key] = r
		}
		var data map[string]any
		if r.e == nil {
			for _, d := range r.d {
				if d.ID == value(cfg, "remote_id") {
					data = d.Data
					break
				}
			}
		}
		h.send(id, b[id], cfg, data)
	}
}
func (h *handler) send(id, token string, cfg, data map[string]any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tokens[id] != token || token == "" || !sameConfig(cfg, h.bound[id]) {
		return
	}
	c := h.clients[id]
	if c == nil || !c.IsConnected() {
		if c != nil {
			c.Disconnect(0)
		}
		opts := mqtt.NewClientOptions().AddBroker(h.info.MQTTBroker).SetClientID("svc-" + deviceNumber(id)).SetUsername(token).SetConnectTimeout(3 * time.Second).SetAutoReconnect(false)
		c = mqtt.NewClient(opts)
		t := c.Connect()
		if !t.WaitTimeout(4*time.Second) || t.Error() != nil {
			return
		}
		h.clients[id] = c
	}
	status := "0"
	if len(data) > 0 {
		data = clone(data)
		data["observed_at"] = time.Now().UTC().Format(time.RFC3339Nano)
		t := c.Publish("devices/telemetry", 1, false, marshal(data))
		if t.WaitTimeout(3*time.Second) && t.Error() == nil {
			status = "1"
		}
	}
	c.Publish("devices/status/"+id, 1, false, status).WaitTimeout(3 * time.Second)
}
