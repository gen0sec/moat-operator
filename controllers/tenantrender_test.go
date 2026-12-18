package controllers

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const tenantAnn = "response-pages-configmap"

func tenantPagesCM(ns, name string, created time.Time, html string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, CreationTimestamp: metav1.NewTime(created)},
		Data:       map[string]string{"block.html": html},
	}
}

// passTenants stands in for the tenant step: the ConfigMaps named in passed
// are handed on as having passed their check, the others are not.
func passTenants(r *IngressReconciler, passed ...string) {
	r.TenantPages = func(ctx context.Context, m *renderModel) error {
		m.tenantPassed = nil
		hosts := map[types.NamespacedName][]string{}
		for host, c := range m.hostTenantPages {
			if _, ok := m.hosts[host]; ok {
				hosts[c.cm] = append(hosts[c.cm], host)
			}
		}
		var keys []types.NamespacedName
		for k := range hosts {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		for _, k := range keys {
			var cm corev1.ConfigMap
			if err := r.Get(ctx, k, &cm); err != nil {
				return err
			}
			ts, _, reason, _ := resolveTenantPages(&cm)
			if reason != "" {
				continue
			}
			for _, p := range passed {
				if p == k.Namespace+"/"+k.Name {
					sort.Strings(hosts[k])
					(&tenantStep{}).admit(m, ts, hosts[k], tenantEntry{Hash: ts.Hash, Result: tenantPassed})
				}
			}
		}
		return nil
	}
}

func tenantFile(ns, name, page string) string {
	return "page.tenant." + tenantPageID(ns, name) + "." + page
}

func tenantKeys(data map[string]string) []string {
	var out []string
	for k := range data {
		if strings.HasPrefix(k, "page.tenant.") {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

var tenantT0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestTenantRender_APassedSetRendersAndItsHostUsesIt(t *testing.T) {
	r := setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false,
		annotated(ingressIn("a", "shop", "shop.example.com", "/"), tenantAnn, "pages"),
		annotated(ingressIn("a", "plain", "plain.example.com", "/")),
		tenantPagesCM("a", "pages", tenantT0, "<p>mine</p>"))
	passTenants(r, "a/pages")
	data := setsRender(t, r)
	file := tenantFile("a", "pages", "block.html")
	if data[file] != "<p>mine</p>" {
		t.Fatalf("%s = %q; keys %v", file, data[file], tenantKeys(data))
	}
	if got := hostBlock(t, data[UpstreamsKey], "shop.example.com"); !strings.Contains(got, "response_pages:\n      block: { html: \""+file+"\" }\n") {
		t.Errorf("the host does not use its set:\n%s", got)
	}
	if got := hostBlock(t, data[UpstreamsKey], "plain.example.com"); strings.Contains(got, "response_pages") {
		t.Errorf("a host that chose nothing has a block:\n%s", got)
	}
	if data["page.global.block.html"] != "<p>global</p>" {
		t.Errorf("the global page is gone")
	}
}

func TestTenantRender_APendingOrRefusedSetLeavesTheHostOnTheGlobalPages(t *testing.T) {
	r := setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false,
		annotated(ingressIn("a", "shop", "shop.example.com", "/"), tenantAnn, "pages"),
		tenantPagesCM("a", "pages", tenantT0, "<p>mine</p>"))
	passTenants(r)
	data := setsRender(t, r)
	if got := tenantKeys(data); len(got) != 0 {
		t.Errorf("tenant files without a pass: %v", got)
	}
	if strings.Contains(hostBlock(t, data[UpstreamsKey], "shop.example.com"), "response_pages") {
		t.Errorf("the host has a block:\n%s", data[UpstreamsKey])
	}
	if data["page.global.block.html"] == "" {
		t.Errorf("the global pages are gone")
	}
}

func TestTenantRender_SwitchOffIsByteIdentical(t *testing.T) {
	objs := func(withAnn bool) []client.Object {
		shop := ingressIn("a", "shop", "shop.example.com", "/")
		if withAnn {
			shop = annotated(shop, tenantAnn, "pages")
		}
		return []client.Object{shop, tenantPagesCM("a", "pages", tenantT0, "<p>mine</p>")}
	}
	off := setsRender(t, setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false, objs(true)...))
	plain := setsRender(t, setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false, objs(false)...))
	if len(off) != len(plain) {
		t.Fatalf("keys differ: %v vs %v", off, plain)
	}
	for k, v := range plain {
		if off[k] != v {
			t.Errorf("%s differs with the switch off:\n%s\n---\n%s", k, off[k], v)
		}
	}
	// With the switch on and nothing chosen, the output is the same too.
	r := setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false, objs(false)...)
	passTenants(r, "a/pages")
	on := setsRender(t, r)
	for k, v := range plain {
		if on[k] != v {
			t.Errorf("%s differs with the switch on and no claim", k)
		}
	}
	if len(on) != len(plain) {
		t.Errorf("keys differ with the switch on and no claim: %v", on)
	}
}

func TestTenantRender_NoAdminPagesMeansNoTenantFiles(t *testing.T) {
	r := setsReconciler(t, &objEvents{}, nil, false,
		annotated(ingressIn("a", "shop", "shop.example.com", "/"), tenantAnn, "pages"),
		tenantPagesCM("a", "pages", tenantT0, "<p>mine</p>"))
	passTenants(r, "a/pages")
	data := setsRender(t, r)
	if got := tenantKeys(data); len(got) != 0 {
		t.Errorf("tenant files without admin pages: %v", got)
	}
	if strings.Contains(data[UpstreamsKey], "response_pages") {
		t.Errorf("a block without admin pages:\n%s", data[UpstreamsKey])
	}
}

func TestTenantRender_OneTenantsSetNeverReachesAnotherHost(t *testing.T) {
	r := setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false,
		annotated(ingressIn("a", "shop", "shop.example.com", "/"), tenantAnn, "pages"),
		annotated(ingressIn("b", "other", "other.example.com", "/"), tenantAnn, "pages"),
		annotated(ingressIn("c", "plain", "plain.example.com", "/")),
		tenantPagesCM("a", "pages", tenantT0, "<p>a</p>"),
		tenantPagesCM("b", "pages", tenantT0, "<p>b</p>"))
	passTenants(r, "a/pages", "b/pages")
	data := setsRender(t, r)
	fa, fb := tenantFile("a", "pages", "block.html"), tenantFile("b", "pages", "block.html")
	if data[fa] != "<p>a</p>" || data[fb] != "<p>b</p>" {
		t.Fatalf("files: %v", tenantKeys(data))
	}
	shop, other, plain := hostBlock(t, data[UpstreamsKey], "shop.example.com"), hostBlock(t, data[UpstreamsKey], "other.example.com"), hostBlock(t, data[UpstreamsKey], "plain.example.com")
	if !strings.Contains(shop, fa) || strings.Contains(shop, fb) {
		t.Errorf("shop:\n%s", shop)
	}
	if !strings.Contains(other, fb) || strings.Contains(other, fa) {
		t.Errorf("other:\n%s", other)
	}
	if strings.Contains(plain, "response_pages") {
		t.Errorf("plain:\n%s", plain)
	}
}

func TestTenantRender_AnAdminResponsePagesClaimWins(t *testing.T) {
	both := annotated(ingressIn("a", "shop", "shop.example.com", "/"), pageSetKey, "strict", tenantAnn, "pages")
	first := annotated(ingressIn("a", "first", "first.example.com", "/"), pageSetKey, "strict")
	second := hstsRoute("a", "second", "first.example.com", "/x", tenantAnn, "pages")
	early := hstsRoute("a", "0-early", "late.example.com", "/", tenantAnn, "pages")
	late := annotated(ingressIn("a", "z-late", "late.example.com", "/y"), pageSetKey, "strict")
	r := setsReconciler(t, &objEvents{}, setsPages("<p>s</p>"), false, both, first, second, early, late,
		tenantPagesCM("a", "pages", tenantT0, "<p>mine</p>"))
	passTenants(r, "a/pages")
	data := setsRender(t, r)
	if got := tenantKeys(data); len(got) != 0 {
		t.Errorf("tenant files although admin sets claim every host: %v", got)
	}
	for _, h := range []string{"shop.example.com", "first.example.com", "late.example.com"} {
		if got := hostBlock(t, data[UpstreamsKey], h); !strings.Contains(got, strictBlock) {
			t.Errorf("%s lost the admin set:\n%s", h, got)
		}
	}
}

func TestTenantRender_HostSourcesNamesTheObjectThatChoseTheSet(t *testing.T) {
	r := setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false,
		annotated(ingressIn("a", "shop", "shop.example.com", "/"), tenantAnn, "pages"),
		annotated(ingressIn("a", "nope", "nope.example.com", "/"), tenantAnn, "pages2"),
		tenantPagesCM("a", "pages", tenantT0, "<p>mine</p>"),
		tenantPagesCM("a", "pages2", tenantT0, "<p>mine</p>"))
	passTenants(r, "a/pages")
	var m *renderModel
	step := r.TenantPages
	r.TenantPages = func(ctx context.Context, rm *renderModel) error {
		m = rm
		return step(ctx, rm)
	}
	setsRender(t, r)
	var got []string
	for _, o := range m.hostSources("shop.example.com") {
		got = append(got, o.GetNamespace()+"/"+o.GetName())
	}
	if len(got) != 1 || got[0] != "a/shop" {
		t.Errorf("sources of a rendered tenant host = %v", got)
	}
	if got := m.hostSources("nope.example.com"); len(got) != 0 {
		t.Errorf("a host whose set is not rendered has sources %v", got)
	}
}

func TestTenantRender_OverflowDropsTheNewestSetFirst(t *testing.T) {
	const size = 40 << 10
	html := strings.Repeat("x", size)
	build := func(filler int) *IngressReconciler {
		fill := ingressIn("pad", "fill", "fill.example.com", "/"+strings.Repeat("y", filler))
		objs := []client.Object{fill}
		for i, ns := range []string{"mid", "new", "old"} {
			objs = append(objs,
				annotated(ingressIn(ns, "web", ns+".example.com", "/"), tenantAnn, "pages"),
				tenantPagesCM(ns, "pages", tenantT0.Add(time.Duration(map[string]int{"old": 1, "mid": 2, "new": 3}[ns])*time.Hour), html))
			_ = i
		}
		events := &objEvents{}
		r := setsReconciler(t, events, blockSet("<p>global</p>"), false, objs...)
		passTenants(r, "old/pages", "mid/pages", "new/pages")
		return r
	}
	// Measure the file without any tenant page, then fill it to leave room
	// for two sets of 40 KiB and not for three.
	probe := setsRender(t, setsReconciler(t, &objEvents{}, blockSet("<p>global</p>"), false,
		ingressIn("pad", "fill", "fill.example.com", "/"+strings.Repeat("y", 1000))))
	base := len(probe[UpstreamsKey]) - 1000
	filler := maxRoutesConfigMapBytes - base - len("<p>global</p>") - 2*size - 20<<10 - 3*400
	r := build(filler)
	data := setsRender(t, r)
	if got := len(data[UpstreamsKey]); got < maxRoutesConfigMapBytes-3*size {
		t.Fatalf("the filler is too small (%d) to force a drop", got)
	}
	want := []string{tenantFile("mid", "pages", "block.html"), tenantFile("old", "pages", "block.html")}
	sort.Strings(want)
	if got := tenantKeys(data); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("tenant files = %v, want %v (the newest dropped)", got, want)
	}
	if strings.Contains(hostBlock(t, data[UpstreamsKey], "new.example.com"), "response_pages") {
		t.Errorf("the dropped set's host has a block")
	}
	for _, h := range []string{"old.example.com", "mid.example.com"} {
		if !strings.Contains(hostBlock(t, data[UpstreamsKey], h), "response_pages") {
			t.Errorf("%s lost its set", h)
		}
	}
	if data["page.global.block.html"] == "" {
		t.Errorf("the global pages were dropped before the newest tenant set")
	}
	ev := r.Recorder.(*objEvents)
	if got := ev.reason("ResponsePagesTenantTooLarge"); len(got) == 0 {
		t.Errorf("no ResponsePagesTenantTooLarge event: %v", ev.got)
	}
	size2 := 0
	for k, v := range data {
		size2 += len(k) + len(v)
	}
	if size2 > maxRoutesConfigMapBytes {
		t.Errorf("the ConfigMap holds %d bytes, over %d", size2, maxRoutesConfigMapBytes)
	}
}

// settleTenant renders and passes every check Job, until a render leaves
// nothing to pass.
func settleTenant(e *proxyEnv, p *synapsev1alpha1.SynapseProxy, done map[string]bool) {
	e.t.Helper()
	if _, err := e.routes.Reconcile(e.ctx, reqFor(p)); err != nil {
		e.t.Fatal(err)
	}
	for range 8 {
		e.renderRoutes(p)
		e.renderRoutes(p)
		fresh := false
		for _, j := range append(e.routesJobs(), e.tenantJobs()...) {
			if !done[j.Name] {
				done[j.Name] = true
				fresh = true
				e.ran(j, 0, "")
			}
		}
		if !fresh {
			return
		}
	}
	e.t.Fatal("the checks do not settle")
}

func (e *proxyEnv) liveRoutesData(p *synapsev1alpha1.SynapseProxy) map[string]string {
	e.t.Helper()
	var cm corev1.ConfigMap
	if !e.get(proxyUpstreamsName(p).Name, &cm) {
		e.t.Fatal("no routes ConfigMap")
	}
	return cm.Data
}

func anyValueHas(data map[string]string, sub string) bool {
	for _, v := range data {
		if strings.Contains(v, sub) {
			return true
		}
	}
	return false
}

// holdingRoutesJob renders until some routes check holds a candidate whose
// file `file` equals want, running the checks that hold something else on
// the way. It fails when the live ConfigMap gets the content first.
func holdingRoutesJob(e *proxyEnv, p *synapsev1alpha1.SynapseProxy, file, want string, done map[string]bool) batchv1.Job {
	e.t.Helper()
	for range 8 {
		e.renderRoutes(p)
		e.renderRoutes(p)
		if e.liveRoutesData(p)[file] == want {
			e.t.Fatalf("%q is live before a routes check passed it", want)
		}
		for _, j := range e.routesJobs() {
			var c corev1.ConfigMap
			if e.get(j.Name, &c) && c.Data[file] == want && !done[j.Name] {
				return j
			}
		}
		for _, j := range e.routesJobs() {
			if !done[j.Name] {
				done[j.Name] = true
				e.ran(j, 0, "")
			}
		}
	}
	e.t.Fatalf("no routes check holds %q for %s", want, file)
	return batchv1.Job{}
}

// noRoutesJobHolds fails when some routes check holds a candidate with a
// file named file whose content is want, or any content when want is empty.
func noRoutesJobHolds(e *proxyEnv, file, want, why string) {
	e.t.Helper()
	for _, j := range e.routesJobs() {
		var c corev1.ConfigMap
		if !e.get(j.Name, &c) {
			continue
		}
		if got, ok := c.Data[file]; ok && (want == "" || got == want) {
			e.t.Fatalf("a routes check holds %q for %s %s", got, file, why)
		}
	}
}

func TestTenantRender_AnEditedSetRendersOnlyAfterItsCheckAndTheRoutesCheckPassItsCheckAndTheRoutesCheckPass(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claimRoute(e, p, "a.example.com", map[string]string{tenantAnnotation: "tenant"})
	done := map[string]bool{}
	settleTenant(e, p, done)
	file := tenantFile(e.ns, "tenant", "block.html")
	if got := e.liveRoutesData(p)[file]; got != "<p>one</p>" {
		t.Fatalf("the passed set is not rendered: %q; %v", got, tenantKeys(e.liveRoutesData(p)))
	}

	e.setTenantCM("tenant", page("<p>two</p>"))
	e.renderRoutes(p)
	e.renderRoutes(p)
	if anyValueHas(e.liveRoutesData(p), "<p>two</p>") {
		t.Fatalf("edited content is served before its check passed")
	}
	noRoutesJobHolds(e, file, "<p>two</p>", "while the check of the edit is pending")

	for _, j := range e.tenantJobs() {
		if !done[j.Name] {
			done[j.Name] = true
			e.ran(j, 0, "")
		}
	}
	holding := holdingRoutesJob(e, p, file, "<p>two</p>", done)
	if anyValueHas(e.liveRoutesData(p), "<p>two</p>") {
		t.Fatalf("edited content is served before the routes check passed it")
	}
	done[holding.Name] = true
	e.ran(holding, 0, "")
	e.renderRoutes(p)
	if got := e.liveRoutesData(p)[file]; got != "<p>two</p>" {
		t.Errorf("the edited set is not rendered after both checks: %q", got)
	}
}

func TestTenantRender_TheWholeCandidateGoesThroughTheRoutesCheck(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claimRoute(e, p, "a.example.com", map[string]string{tenantAnnotation: "tenant"})
	e.renderRoutes(p)
	e.renderRoutes(p)
	file := tenantFile(e.ns, "tenant", "block.html")
	noRoutesJobHolds(e, file, "", "while its tenant check is pending")
	for _, j := range e.tenantJobs() {
		e.ran(j, 0, "")
	}
	job := holdingRoutesJob(e, p, file, "<p>one</p>", map[string]bool{})
	var c corev1.ConfigMap
	if !e.get(job.Name, &c) || !strings.Contains(c.Data[UpstreamsKey], file) {
		t.Fatalf("the routes check holds the tenant file but not the routes that name it")
	}
	if _, ok := e.liveRoutesData(p)[file]; ok {
		t.Fatal("the tenant file was written before the routes check passed it")
	}
}
