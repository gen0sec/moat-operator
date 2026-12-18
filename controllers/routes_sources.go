package controllers

import (
	"sigs.k8s.io/controller-runtime/pkg/client"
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
