package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

// One long-lived subscription for each approved source credential/prefix
// combination, not one connection per device. All retained samples are rejected.
type receivedFrame struct {
	d         remoteDevice
	at        time.Time
	inventory *tasmotaInventory
	revision  uint64
}
type sourceGroup struct {
	key    [32]byte
	cfg    map[string]any
	frames chan receivedFrame
	stop   context.CancelFunc
}
type bindingSeen struct {
	token       string
	cfg         map[string]any
	since       time.Time
	last        time.Time
	offlineSent bool
	gen         uint64
}

func streamKey(id string, cfg map[string]any) [32]byte {
	scope := value(cfg, streamScopeField)
	if scope == "" {
		scope = marshal([]string{"independent", id})
	}
	return sha256.Sum256([]byte(marshal(map[string]any{
		"scope": scope, "broker": os.Getenv("MQTT_SOURCE_BROKER"), "prefix": value(cfg, "topic_prefix"), "user": value(cfg, "mqtt_username"), "password": value(cfg, "mqtt_password"),
	})))
}
func deadline(cfg map[string]any) time.Duration {
	n, ok := cfg["offline_after_seconds"].(float64)
	if !ok || n < 30 || n > 86400 || n != float64(int(n)) {
		return 660 * time.Second
	}
	return time.Duration(n) * time.Second
}
func sourceClient(cfg map[string]any, callback mqtt.MessageHandler) (mqtt.Client, error) {
	prefix, e := validScope(cfg)
	if e != nil {
		return nil, e
	}
	raw := os.Getenv("MQTT_SOURCE_BROKER")
	u, e := url.Parse(raw)
	if e != nil || u.Host == "" || (u.Scheme != "tcp" && u.Scheme != "ssl") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("operator source broker invalid")
	}
	opts := mqtt.NewClientOptions().AddBroker(raw).SetClientID(fmt.Sprintf("tp-%s-stream-%d", sourceKind, time.Now().UnixNano())).SetUsername(value(cfg, "mqtt_username")).SetPassword(value(cfg, "mqtt_password")).SetConnectTimeout(3 * time.Second).SetAutoReconnect(false).SetCleanSession(true)
	c := mqtt.NewClient(opts)
	t := c.Connect()
	if !t.WaitTimeout(4*time.Second) || t.Error() != nil {
		c.Disconnect(0)
		return nil, fmt.Errorf("source MQTT connect failed")
	}
	filters := map[string]byte{prefix + "/discovery/+/config": 1}
	if prefix == "tasmota" {
		filters["tele/+/SENSOR"] = 1
		filters["tele/+/STATE"] = 1
	} else {
		filters[prefix+"/tele/+/SENSOR"] = 1
		filters[prefix+"/tele/+/STATE"] = 1
	}
	t = c.SubscribeMultiple(filters, callback)
	if !t.WaitTimeout(3*time.Second) || t.Error() != nil {
		c.Disconnect(0)
		return nil, fmt.Errorf("source MQTT subscribe failed")
	}
	return c, nil
}

// discovery is retained identity metadata, never telemetry. A reconnect resets
// the map; conflicting MACs that claim one topic are not admitted.
type tasmotaInventory struct {
	mu       sync.Mutex
	byID     map[string]string
	revision uint64
	active   bool
}

func (i *tasmotaInventory) ingest(prefix string, f frame, at time.Time) (receivedFrame, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if len(f.payload) > 65536 || len(f.topic) > 512 {
		return receivedFrame{}, false
	}
	if strings.HasPrefix(f.topic, prefix+"/discovery/") {
		parts := strings.Split(strings.TrimPrefix(f.topic, prefix+"/"), "/")
		if len(parts) != 3 || parts[0] != "discovery" || parts[2] != "config" || !segment.MatchString(parts[1]) {
			return receivedFrame{}, false
		}
		id := parts[1]
		m := jsonMap(f.payload)
		t, _ := m["t"].(string)
		ft, _ := m["ft"].(string)
		if !segment.MatchString(t) || (ft != prefix+"/%prefix%/%topic%/" && !(prefix == "tasmota" && ft == "%prefix%/%topic%/")) {
			if _, ok := i.byID[id]; ok {
				delete(i.byID, id)
				i.revision++
			}
			return receivedFrame{}, false
		}
		if _, ok := i.byID[id]; !ok && len(i.byID) >= 256 {
			// Do not silently drop new conflicting identities and keep
			// routing against the incomplete map: fail closed until reconnect.
			i.byID = nil
			i.revision++
			return receivedFrame{}, false
		}
		if i.byID != nil && i.byID[id] != t {
			i.byID[id] = t
			i.revision++
		}
		return receivedFrame{}, false
	}
	if f.retained || i.byID == nil {
		return receivedFrame{}, false
	}
	path := f.topic
	if prefix != "tasmota" {
		if !strings.HasPrefix(path, prefix+"/") {
			return receivedFrame{}, false
		}
		path = strings.TrimPrefix(path, prefix+"/")
	}
	parts := strings.Split(path, "/")
	if len(parts) != 3 || parts[0] != "tele" || (parts[2] != "SENSOR" && parts[2] != "STATE") {
		return receivedFrame{}, false
	}
	id := ""
	for mac, topic := range i.byID {
		if topic == parts[1] {
			if id != "" {
				return receivedFrame{}, false
			}
			id = mac
		}
	}
	if id == "" {
		return receivedFrame{}, false
	}
	data := map[string]any{}
	flatten(data, "", jsonMap(f.payload), 0)
	if len(data) == 0 {
		return receivedFrame{}, false
	}
	return receivedFrame{d: remoteDevice{ID: id, Name: parts[1], Data: data}, at: at, revision: i.revision}, true
}
func streamSource(ctx context.Context, g *sourceGroup) {
	prefix := value(g.cfg, "topic_prefix")
	for ctx.Err() == nil {
		inventory := &tasmotaInventory{byID: map[string]string{}, active: true}
		callback := func(_ mqtt.Client, m mqtt.Message) {
			if ctx.Err() != nil {
				return
			}
			f, ok := inventory.ingest(prefix, frame{m.Topic(), m.Payload(), m.Retained()}, time.Now())
			if !ok {
				return
			}
			f.inventory = inventory
			select {
			case <-ctx.Done():
			case g.frames <- f:
			default:
			}
		}
		c, e := sourceClient(g.cfg, callback)
		if e == nil {
			tick := time.NewTicker(time.Second)
			active := true
			for active {
				select {
				case <-ctx.Done():
					active = false
				case <-tick.C:
					active = c.IsConnected()
				}
			}
			tick.Stop()
			c.Disconnect(0)
		}
		inventory.mu.Lock()
		inventory.active = false
		inventory.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

// Run source streams separately from the bounded one-shot discovery API.
// A binding becomes online only on fresh valid telemetry, and goes offline
// after its configured deadline; startup does not replay cached values.
func (h *handler) runStreams(ctx context.Context) {
	groups := map[[32]byte]*sourceGroup{}
	seen := map[string]*bindingSeen{}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	defer func() {
		for _, g := range groups {
			g.stop()
		}
		for id := range h.boundIDs() {
			_ = h.OnDeviceDelete(context.Background(), sdk.DeviceDeleteRequest{DeviceID: id})
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-h.streamWake:
		}
		now := time.Now()
		configs, tokens, generations := h.streamSnapshot()
		desired := map[[32]byte]map[string]any{}
		for id, cfg := range configs {
			if _, e := validScope(cfg); e != nil || !authorizedIdentity(cfg) {
				continue
			}
			key := streamKey(id, cfg)
			desired[key] = cfg
			if v := seen[id]; v == nil || v.token != tokens[id] || v.gen != generations[id] || !sameConfig(v.cfg, cfg) {
				seen[id] = &bindingSeen{cfg: cfg, token: tokens[id], since: now, gen: generations[id]}
			}
		}
		for id := range seen {
			if cfg, ok := configs[id]; !ok || !authorizedIdentity(cfg) {
				delete(seen, id)
			}
		}
		for key, g := range groups {
			if _, ok := desired[key]; !ok {
				g.stop()
				delete(groups, key)
			}
		}
		for key, cfg := range desired {
			if _, ok := groups[key]; ok || len(groups) >= 32 {
				continue
			}
			gctx, cancel := context.WithCancel(ctx)
			g := &sourceGroup{key: key, cfg: cfg, frames: make(chan receivedFrame, 256), stop: cancel}
			groups[key] = g
			go streamSource(gctx, g)
		}
		for key, g := range groups {
			batch := make([]receivedFrame, 0, 64)
		drain:
			for len(batch) < 256 {
				select {
				case f := <-g.frames:
					batch = append(batch, f)
				default:
					break drain
				}
			}
			if len(batch) == 0 {
				continue
			}
			for id, cfg := range configs {
				if streamKey(id, cfg) != key || !authorizedIdentity(cfg) {
					continue
				}
				v := seen[id]
				if v == nil {
					continue
				}
				data, latest := freshData(batch, value(cfg, "remote_id"), v.since, time.Now(), deadline(cfg))
				if len(data) > 0 {
					if h.sendFresh(id, tokens[id], cfg, data, generations[id], latest) {
						v.last = latest
						v.offlineSent = false
					}
				}

			}
		}
		for id, v := range seen {
			if v.offlineSent {
				continue
			}
			last := v.last
			if last.IsZero() {
				last = v.since
			}
			if now.Sub(last) >= deadline(v.cfg) {
				if h.sendState(id, v.token, v.cfg, "0", v.gen) {
					v.offlineSent = true
				}
			}
		}
	}
}

// Never refresh the age of old data or merge another radio identity.
func freshData(batch []receivedFrame, id string, since, now time.Time, timeout time.Duration) (map[string]any, time.Time) {
	data := map[string]any{}
	var latest time.Time
	// Each field comes from an admitted fresh frame within this batch only.
	// Keep latest frame order, never replay the previous batch.
	for _, r := range batch {
		if r.inventory != nil {
			r.inventory.mu.Lock()
			valid := r.inventory.active && r.inventory.revision == r.revision
			r.inventory.mu.Unlock()
			if !valid {
				continue
			}
		}
		if r.at.Before(since) || r.at.After(now) || now.Sub(r.at) >= timeout || r.d.ID != id {
			continue
		}
		if latest.IsZero() || !r.at.Before(latest) {
			for k, v := range r.d.Data {
				data[k] = v
			}
			latest = r.at
		}
	}
	return data, latest
}
