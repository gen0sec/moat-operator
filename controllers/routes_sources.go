package controllers

import (
	"fmt"
	"maps"
	"reflect"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// routeSources says which objects a part of the routes file came from. It
// is read only to tell the objects of a refused change; it never reaches the
// file or its hash.
type routeSources interface {
	// routeFrom is the object that brought the route at host and path key.
	routeFrom(host, path string) client.Object
	// hostSources are the objects that brought what a host has besides its
	// routes: its certificate, its passthrough, its HSTS policy.
	hostSources(host string) []client.Object
}

// noteHostSource records obj as a source of what host has besides its routes.
func (m *renderModel) noteHostSource(host string, obj client.Object) {
	if obj == nil {
		return
	}
	if m.hostFrom == nil {
		m.hostFrom = map[string][]client.Object{}
	}
	key := ownerKey(obj)
	for _, o := range m.hostFrom[host] {
		if ownerKey(o) == key {
			return
		}
	}
	m.hostFrom[host] = append(m.hostFrom[host], obj)
}

func (m *renderModel) routeFrom(host, path string) client.Object {
	if rc := m.hosts[host][path]; rc != nil {
		return rc.from
	}
	return nil
}

func (m *renderModel) hostSources(host string) []client.Object {
	out := append([]client.Object(nil), m.hostFrom[host]...)
	if m.tenantSetFor(host) != nil {
		if c := m.hostTenantPages[host]; c.obj != nil {
			out = append(out, c.obj)
		}
	}
	if c, ok := m.hostHSTS[host]; ok && c.obj != nil {
		key := ownerKey(c.obj)
		dup := false
		for _, o := range out {
			dup = dup || ownerKey(o) == key
		}
		if !dup {
			out = append(out, c.obj)
		}
	}
	return out
}

// routePart is a route of the file, by host and path key.
type routePart struct{ host, path string }

// changedParts is what a routes file has that another does not. A part that
// is only in the live file (a removed route or host) is not listed: nothing
// of the candidate brought it.
type changedParts struct {
	// routes are the routes that are new or differ, by host and path key.
	routes []routePart
	// hosts are the hosts whose own keys, besides their paths, are new or
	// differ.
	hosts []string
	// proxyWide says a key outside hosts differs. No object brought it.
	proxyWide bool
}

// changedRouteParts compares the live routes file with a candidate. An error
// says one of them cannot be read, and so that nothing can be told.
func changedRouteParts(live, want string) (changedParts, error) {
	var out changedParts
	l, err := parseRoutesFile(live)
	if err != nil {
		return out, fmt.Errorf("live routes: %w", err)
	}
	w, err := parseRoutesFile(want)
	if err != nil {
		return out, fmt.Errorf("candidate routes: %w", err)
	}
	for k, v := range w {
		if k != "hosts" && !reflect.DeepEqual(v, l[k]) {
			out.proxyWide = true
		}
	}
	for k := range l {
		if _, ok := w[k]; !ok && k != "hosts" {
			out.proxyWide = true
		}
	}
	lh, wh := asMap(l["hosts"]), asMap(w["hosts"])
	for _, host := range sortedAnyKeys(wh) {
		wHost, lHost := asMap(wh[host]), asMap(lh[host])
		_, hostThere := lh[host]
		hostChanged := !hostThere
		for k, v := range wHost {
			if k != "paths" && !reflect.DeepEqual(v, lHost[k]) {
				hostChanged = true
			}
		}
		for k := range lHost {
			if _, ok := wHost[k]; !ok && k != "paths" {
				hostChanged = true
			}
		}
		if hostChanged {
			out.hosts = append(out.hosts, host)
		}
		wp, lp := asMap(wHost["paths"]), asMap(lHost["paths"])
		for _, path := range sortedAnyKeys(wp) {
			if old, ok := lp[path]; !ok || !reflect.DeepEqual(old, wp[path]) {
				out.routes = append(out.routes, routePart{host, path})
			}
		}
	}
	return out, nil
}

func parseRoutesFile(s string) (map[string]any, error) {
	var m map[string]any
	if err := yaml.Unmarshal([]byte(s), &m); err != nil {
		return nil, err
	}
	return m, nil
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func sortedAnyKeys(m map[string]any) []string {
	return slices.Sorted(maps.Keys(m))
}

// maxBlamedObjects is how many objects a refused change may name. Past it
// the change is too wide to say whose it is, and only the proxy is told.
const maxBlamedObjects = 20

// blamedObject is an object that brought a part of a refused change, and the
// hosts of that part.
type blamedObject struct {
	obj   client.Object
	hosts []string
}

// blameRefusal names the objects that brought what a candidate changes in
// the live routes file. It names none when it cannot be sure: a file that
// cannot be read, no sources, or too many objects.
func blameRefusal(live string, c routesCandidate) []blamedObject {
	if c.Sources == nil {
		return nil
	}
	parts, err := changedRouteParts(live, c.Upstreams)
	if err != nil {
		return nil
	}
	byKey := map[string]*blamedObject{}
	var order []string
	add := func(o client.Object, host string) {
		if o == nil {
			return
		}
		key := ownerKey(o)
		b := byKey[key]
		if b == nil {
			b = &blamedObject{obj: o}
			byKey[key] = b
			order = append(order, key)
		}
		if !slices.Contains(b.hosts, host) {
			b.hosts = append(b.hosts, host)
		}
	}
	for _, rp := range parts.routes {
		add(c.Sources.routeFrom(rp.host, rp.path), rp.host)
	}
	for _, h := range parts.hosts {
		for _, o := range c.Sources.hostSources(h) {
			add(o, h)
		}
	}
	if len(order) > maxBlamedObjects {
		return nil
	}
	slices.Sort(order)
	out := make([]blamedObject, 0, len(order))
	for _, k := range order {
		slices.Sort(byKey[k].hosts)
		out = append(out, *byKey[k])
	}
	return out
}
