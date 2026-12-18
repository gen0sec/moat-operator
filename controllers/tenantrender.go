package controllers

import (
	"sort"

	corev1 "k8s.io/api/core/v1"
)

// tenantSetFor is the passed tenant set the host serves, or nil. A tenant set
// is served only while the admin pages are, and never on a host that an admin
// response-pages claim holds.
func (m *renderModel) tenantSetFor(host string) *passedTenantSet {
	if m.pages == nil {
		return nil
	}
	if _, ok := m.hostPageSet[host]; ok {
		return nil
	}
	c, ok := m.hostTenantPages[host]
	if !ok {
		return nil
	}
	for i := range m.tenantPassed {
		if m.tenantPassed[i].Namespace == c.cm.Namespace && m.tenantPassed[i].Name == c.cm.Name {
			return &m.tenantPassed[i]
		}
	}
	return nil
}

// renderedTenantSets are the passed tenant sets that some host serves.
func (m *renderModel) renderedTenantSets() []*passedTenantSet {
	seen := map[*passedTenantSet]bool{}
	var out []*passedTenantSet
	for host := range m.hostTenantPages {
		if _, ok := m.hosts[host]; !ok {
			continue
		}
		if ts := m.tenantSetFor(host); ts != nil && !seen[ts] {
			seen[ts] = true
			out = append(out, ts)
		}
	}
	return out
}

// tenantBytes is the size of the files of the tenant sets that are rendered.
func (m *renderModel) tenantBytes() int {
	n := 0
	for _, ts := range m.renderedTenantSets() {
		n += ts.Set.size()
	}
	return n
}

// pageFiles are the page files of the routes ConfigMap: the admin pages and
// the tenant sets that are rendered.
func (m *renderModel) pageFiles() map[string]string {
	files := m.pages.fileData()
	for _, ts := range m.renderedTenantSets() {
		if files == nil {
			files = map[string]string{}
		}
		for n, c := range ts.Set.Files {
			files[n] = string(c)
		}
	}
	return files
}

// dropNewestTenantSet stops serving the newest rendered tenant set, and
// returns it. Newest is the latest creation time of its ConfigMap, then the
// greater namespace/name. An edit does not make a set newer.
func (m *renderModel) dropNewestTenantSet() *passedTenantSet {
	sets := m.renderedTenantSets()
	if len(sets) == 0 {
		return nil
	}
	sort.Slice(sets, func(i, j int) bool {
		a, b := sets[i], sets[j]
		if !a.Created.Equal(b.Created) {
			return a.Created.After(b.Created)
		}
		return a.Namespace+"/"+a.Name > b.Namespace+"/"+b.Name
	})
	newest := sets[0]
	kept := m.tenantPassed[:0:0]
	for _, ts := range m.tenantPassed {
		if ts.Namespace != newest.Namespace || ts.Name != newest.Name {
			kept = append(kept, ts)
		}
	}
	m.tenantPassed = kept
	return newest
}

// tenantSetsTooLarge tells the proxy, and each object that chose a dropped
// set, that the set does not fit the routes ConfigMap. It names no other
// tenant.
func (r *IngressReconciler) tenantSetsTooLarge(m *renderModel, dropped []*passedTenantSet) {
	bytes := 0
	told := map[string]bool{}
	for _, ts := range dropped {
		bytes += ts.Set.size()
		hosts := make([]string, 0, len(m.hostTenantPages))
		for host := range m.hostTenantPages {
			hosts = append(hosts, host)
		}
		sort.Strings(hosts)
		for _, host := range hosts {
			c := m.hostTenantPages[host]
			if c.cm.Namespace != ts.Namespace || c.cm.Name != ts.Name || c.obj == nil {
				continue
			}
			key := ownerKey(c.obj)
			if told[key] {
				continue
			}
			told[key] = true
			r.emit(c.obj, corev1.EventTypeWarning, "ResponsePagesTenantTooLarge",
				"host %s: the response pages of ConfigMap %s do not fit the routes ConfigMap, which holds %d bytes; the host serves the global pages", host, c.cm.Name, maxRoutesConfigMapBytes)
		}
	}
	r.emit(r.EventsOn, corev1.EventTypeWarning, "ResponsePagesTenantTooLarge",
		"%d tenant response page set(s) (%d bytes), the newest first, do not fit the routes ConfigMap, which holds %d bytes; their hosts serve the global pages", len(dropped), bytes, maxRoutesConfigMapBytes)
}
