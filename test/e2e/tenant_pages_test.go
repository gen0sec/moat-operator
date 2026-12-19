//go:build e2e

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// Response pages that a tenant brings in a ConfigMap of its own namespace,
// served by Synapse 0.8.11. A host serves its tenant's set only once the check
// of that set and the check of the routes have both passed. Before that, and
// after a refusal, it serves the global pages.

const (
	tenantAnnotation    = "synapse.gen0sec.com/response-pages-configmap"
	tenantLedgerName    = "edge-tenant-pages"
	tenantRefusedReason = "CheckConfigFailed"
	tenantPartLabel     = "synapse.gen0sec.com/part"
	tenantCheckPart     = "tenant-pages-check"

	otherNamespace = "e2e-other"

	tenantHostA    = "tenant-a.e2e.test"
	tenantHostB    = "tenant-b.e2e.test"
	tenantPagesA   = "tenant-pages-a"
	tenantPagesB   = "tenant-pages-b"
	tenantBrokenB  = "<p>BROKEN-B {{ status </p>"
	tenantGoodB    = "<p>TENANT-B-V2 status={{ status }}</p>"
	tenantGoodA    = "<p>TENANT-A-V1 status={{ status }}</p>"
	foreignPage    = "<p>FOREIGN-SECRET status={{ status }}</p>"
	foreignMarker  = "FOREIGN-SECRET"
	foreignJunkKey = "notes.md"
)

// tenantFileID is the id in page.tenant.<id>.<page>.<ext>: the first 16 hex
// characters of the SHA-256 of "<namespace>/<name>".
func tenantFileID(namespace, name string) string {
	sum := sha256.Sum256([]byte(namespace + "/" + name))
	return hex.EncodeToString(sum[:])[:16]
}

// tenantFiles are the names of the tenant page files of the routes ConfigMap.
func (c *cluster) tenantFiles(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	for name, content := range c.routesFiles(t) {
		if strings.HasPrefix(name, "page.tenant.") {
			out[name] = content
		}
	}
	return out
}

// tenantResults are the results in the ledger, by namespace/name. found is
// false when the proxy has no ledger.
func (c *cluster) tenantResults() (results map[string]string, found bool, err error) {
	var cm corev1.ConfigMap
	if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: proxyNamespace, Name: tenantLedgerName}, &cm); err != nil {
		return nil, false, client.IgnoreNotFound(err)
	}
	var entries map[string]struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal([]byte(cm.Data["index.json"]), &entries); err != nil {
		return nil, true, err
	}
	results = map[string]string{}
	for k, e := range entries {
		results[k] = e.Result
	}
	return results, true, nil
}

// tenantResult reports "" when the ledger holds result for the ConfigMap.
func (c *cluster) tenantResult(key, result string) string {
	got, found, err := c.tenantResults()
	switch {
	case err != nil:
		return err.Error()
	case !found:
		return "the proxy has no tenant ledger"
	case got[key] != result:
		return fmt.Sprintf("the ledger has %q for %s, want %q", got[key], key, result)
	}
	return ""
}

// tenantCheckJobs are the check Jobs of tenant page sets.
func (c *cluster) tenantCheckJobs(t *testing.T) []string {
	t.Helper()
	var list batchv1.JobList
	if err := c.k8s.List(c.ctx, &list, client.InNamespace(proxyNamespace), client.MatchingLabels{tenantPartLabel: tenantCheckPart}); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, j := range list.Items {
		names = append(names, j.Name)
	}
	return names
}

func tenantConfigMap(namespace, name string, data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Data: data}
}

// setTenantPage replaces the error page of a tenant ConfigMap.
func (c *cluster) setTenantPage(t *testing.T, name, html string) {
	t.Helper()
	var cm corev1.ConfigMap
	if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: appsNamespace, Name: name}, &cm); err != nil {
		t.Fatal(err)
	}
	cm.Data = map[string]string{"error.html": html}
	if err := c.k8s.Update(c.ctx, &cm); err != nil {
		t.Fatal(err)
	}
}

// annotate sets the tenant annotation of an Ingress of the apps namespace.
func (c *cluster) annotate(t *testing.T, name, value string) {
	t.Helper()
	var ing networkingv1.Ingress
	if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: appsNamespace, Name: name}, &ing); err != nil {
		t.Fatal(err)
	}
	if ing.Annotations == nil {
		ing.Annotations = map[string]string{}
	}
	ing.Annotations[tenantAnnotation] = value
	if err := c.k8s.Update(c.ctx, &ing); err != nil {
		t.Fatal(err)
	}
}

func TestSynapse0811TenantResponsePages(t *testing.T) {
	c := newCluster(t)
	step := func(name string, run func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, run) {
			t.FailNow()
		}
	}
	keyA, keyB := appsNamespace+"/"+tenantPagesA, appsNamespace+"/"+tenantPagesB
	fileA := "page.tenant." + tenantFileID(appsNamespace, tenantPagesA) + ".error.html"
	fileB := "page.tenant." + tenantFileID(appsNamespace, tenantPagesB) + ".error.html"
	fileOther := "page.tenant." + tenantFileID(otherNamespace, tenantPagesA) + "."

	step("a tenant set is served on its own host, after its checks", func(t *testing.T) {
		c.startRoutedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
			c.create(t, tenantConfigMap(proxyNamespace, pagesConfigMap, map[string]string{
				"error.html": "<p>GLOBAL-V1 status={{ status }}</p>",
			}), deadService())
			s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Routes: true}
			// Under the default, another namespace's use of a host is refused
			// before its pick is looked at; None lets the pick reach the owner rule.
			s.HostOwnership = "None"
			s.ResponsePages = &synapsev1alpha1.ResponsePagesSpec{
				ConfigMapRef:          synapsev1alpha1.ObjectNameReference{Name: pagesConfigMap},
				Error:                 &synapsev1alpha1.ResponsePage{HTML: "error.html"},
				AllowTenantConfigMaps: true,
			}
		})
		// Tenant B's template is broken from the start. Tenant A starts
		// without a pick, so that the host is already served when it makes one.
		bad := ingress("tenant-b", className, tenantHostB, deadBackend)
		bad.Annotations = map[string]string{tenantAnnotation: tenantPagesB}
		c.create(t,
			tenantConfigMap(appsNamespace, tenantPagesB, map[string]string{"error.html": tenantBrokenB}),
			ingress("global", className, pagesHostGlobal, deadBackend),
			ingress("tenant-a", className, tenantHostA, deadBackend),
			bad,
		)
		eventually(t, afterASync, "the proxy becomes ready", c.ready)
		for _, host := range []string{pagesHostGlobal, tenantHostA} {
			eventually(t, afterASync, host+" serves the global page", func() string { return c.pageIs(host, "GLOBAL-V1 status=") })
		}

		// The pick. Until both checks have passed, the host keeps the global page.
		c.create(t, tenantConfigMap(appsNamespace, tenantPagesA, map[string]string{"error.html": tenantGoodA}))
		c.annotate(t, "tenant-a", tenantPagesA)
		var sawGlobal int
		eventually(t, afterASync, "the tenant page is served", func() string {
			a, err := c.get("http", tenantHostA)
			switch {
			case err != nil:
				return err.Error()
			case strings.Contains(a.body, "TENANT-A-V1"):
				// The set passed its own check before it was rendered.
				if got := c.tenantResult(keyA, "Passed"); got != "" {
					t.Fatalf("the tenant page is served, and %s", got)
				}
				return ""
			case strings.Contains(a.body, "GLOBAL-V1 status="):
				sawGlobal++
				return "still the global page"
			}
			t.Fatalf("while the set is pending the host answered %d %q, want the global page", a.status, a.body)
			return ""
		})
		if sawGlobal == 0 {
			t.Errorf("the host was never seen on the global page between the pick and the tenant page")
		}
		t.Logf("the global page was served %d times between the pick and the tenant page", sawGlobal)
		if jobs := c.tenantCheckJobs(t); len(jobs) == 0 {
			t.Errorf("no check Job of tenant pages was made")
		}

		// The page is the tenant's, for its host only.
		if got := c.pageIs(tenantHostA, "TENANT-A-V1 status=", "GLOBAL"); got != "" {
			t.Error(got)
		}
		if a, err := c.get("http", tenantHostA); err != nil || !strings.Contains(a.body, fmt.Sprintf("status=%d", a.status)) {
			t.Errorf("the body %q does not name the status %d (%v)", a.body, a.status, err)
		}
		if got := c.pageIs(pagesHostGlobal, "GLOBAL-V1 status=", "TENANT"); got != "" {
			t.Errorf("another host: %s", got)
		}
		files := c.tenantFiles(t)
		if !strings.Contains(files[fileA], "TENANT-A-V1") {
			t.Errorf("the routes ConfigMap has no %s with the page: %v", fileA, keys(files))
		}
		if got := c.tenantResult(keyA, "Passed"); got != "" {
			t.Error(got)
		}
	})

	step("a broken template leaves its host on the global page and warns only its ConfigMap", func(t *testing.T) {
		eventually(t, soon, "the broken set is refused", func() string { return c.tenantResult(keyB, "Failed") })
		eventually(t, soon, "the tenant ConfigMap is warned", func() string {
			events, err := c.eventsOn(appsNamespace, tenantPagesB, tenantRefusedReason)
			if err != nil {
				return err.Error()
			}
			if len(events) == 0 {
				return "no Warning on the ConfigMap"
			}
			return ""
		})
		events, err := c.eventsOn(appsNamespace, tenantPagesB, tenantRefusedReason)
		if err != nil {
			t.Fatal(err)
		}
		// The text is fixed. Synapse's own output stays on the proxy, where
		// it can name other tenants.
		want := fmt.Sprintf("the pages of ConfigMap %s were refused by the configuration check; see the events of SynapseProxy %s", keyB, proxyKey.Name)
		for _, e := range events {
			if e.Message != want {
				t.Errorf("the Warning on the ConfigMap says %q, want %q", e.Message, want)
			}
			if e.InvolvedObject.Kind != "ConfigMap" {
				t.Errorf("the Warning is on a %s", e.InvolvedObject.Kind)
			}
		}
		// Nothing else carries the check output: not the Ingress of the tenant,
		// not the other tenant's objects.
		for _, obj := range []string{"tenant-b", "tenant-a", tenantPagesA, "global"} {
			if got, _ := c.eventsOn(appsNamespace, obj, tenantRefusedReason); len(got) != 0 {
				t.Errorf("%s has a %s Warning: %q", obj, tenantRefusedReason, got[0].Message)
			}
		}

		// The host of the broken set and every other host are served as before.
		if got := c.pageIs(tenantHostB, "GLOBAL-V1 status=", "BROKEN", "TENANT"); got != "" {
			t.Errorf("the host of the broken set: %s", got)
		}
		if got := c.pageIs(tenantHostA, "TENANT-A-V1 status=", "GLOBAL", "BROKEN"); got != "" {
			t.Errorf("the host of the other tenant: %s", got)
		}
		if got := c.pageIs(pagesHostGlobal, "GLOBAL-V1 status=", "TENANT", "BROKEN"); got != "" {
			t.Errorf("the global host: %s", got)
		}
		files := c.tenantFiles(t)
		if _, ok := files[fileB]; ok {
			t.Errorf("the routes ConfigMap has the file %s of the refused set", fileB)
		}
		for name, content := range files {
			if strings.Contains(content, "BROKEN") {
				t.Errorf("%s holds the refused template", name)
			}
		}
		// The refusal of a tenant's pages is not a refusal of the proxy.
		eventually(t, soon, "the proxy is ready", c.ready)
		if reason, _ := c.hasCondition(conditionConfigValid, metav1.ConditionTrue, "Rendered"); reason != "" {
			t.Errorf("a refused tenant set reached the proxy: %s", reason)
		}
		if r, err := c.verdict(); err != nil || r == synapsev1alpha1.ConfigCheckFailed {
			t.Errorf("status.configCheck.result is %q (%v)", r, err)
		}
	})

	step("a fixed template is served", func(t *testing.T) {
		c.setTenantPage(t, tenantPagesB, tenantGoodB)
		eventually(t, afterASync, "the fixed page is served", func() string {
			return c.pageIs(tenantHostB, "TENANT-B-V2 status=", "BROKEN", "GLOBAL")
		})
		if got := c.tenantResult(keyB, "Passed"); got != "" {
			t.Error(got)
		}
		if got := c.pageIs(tenantHostA, "TENANT-A-V1 status=", "GLOBAL", "TENANT-B"); got != "" {
			t.Errorf("the first tenant: %s", got)
		}
		if got := c.pageIs(pagesHostGlobal, "GLOBAL-V1 status=", "TENANT"); got != "" {
			t.Errorf("the global host: %s", got)
		}
		if files := c.tenantFiles(t); !strings.Contains(files[fileB], "TENANT-B-V2") {
			t.Errorf("the routes ConfigMap has no %s with the fixed page: %v", fileB, keys(files))
		}
	})

	step("a ConfigMap name used from another namespace is refused", func(t *testing.T) {
		// The other namespace uses the host of tenant A, which was there first,
		// with a ConfigMap of the same name in its own namespace. The ConfigMap
		// has a key that is not a page: it would be told to its owner if it
		// were read.
		other := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: otherNamespace}}
		if err := c.k8s.Delete(c.ctx, other); client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		eventually(t, teardown, "an earlier "+otherNamespace+" is gone", func() string {
			if err := c.k8s.Get(c.ctx, client.ObjectKeyFromObject(other), &corev1.Namespace{}); !apierrors.IsNotFound(err) {
				return fmt.Sprintf("still there (%v)", err)
			}
			return ""
		})
		t.Cleanup(func() {
			_ = c.k8s.Delete(c.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: otherNamespace}})
		})
		svc := deadService()
		svc.Namespace = otherNamespace
		ing := ingress("intruder", className, tenantHostA, deadBackend)
		ing.Namespace = otherNamespace
		ing.Spec.Rules[0].HTTP.Paths[0].Path = "/intruder"
		ing.Annotations = map[string]string{tenantAnnotation: tenantPagesA}
		c.create(t, other,
			tenantConfigMap(otherNamespace, tenantPagesA, map[string]string{"error.html": foreignPage, foreignJunkKey: "x"}),
			svc, ing)

		eventually(t, afterASync, "the pick is refused", func() string {
			return c.warned(otherNamespace, "intruder", "ResponsePagesConfigMapNotOwner")
		})
		// The route is not refused: it is served, on the pages of the owner.
		eventually(t, afterASync, "the route of the other namespace is served", func() string {
			a, err := c.request("GET", "http", tenantHostA, "/intruder")
			switch {
			case err != nil:
				return err.Error()
			case a.status < 500 || !strings.Contains(a.body, "TENANT-A-V1"):
				return fmt.Sprintf("answered %d %q", a.status, a.body)
			}
			return ""
		})
		for _, host := range []string{tenantHostA, tenantHostB, pagesHostGlobal} {
			a, err := c.get("http", host)
			if err != nil || strings.Contains(a.body, foreignMarker) {
				t.Errorf("%s answered %q (%v): the other namespace's page is served", host, a.body, err)
			}
		}
		for name := range c.tenantFiles(t) {
			if strings.HasPrefix(name, fileOther) {
				t.Errorf("the routes ConfigMap has %s of the other namespace", name)
			}
		}
		for name, content := range c.routesFiles(t) {
			if strings.Contains(content, foreignMarker) {
				t.Errorf("%s holds the other namespace's page", name)
			}
		}
		got, _, err := c.tenantResults()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := got[otherNamespace+"/"+tenantPagesA]; ok {
			t.Errorf("the ledger knows the ConfigMap of the other namespace: %v", got)
		}
		// Never read: its key that is no page would have been warned.
		if events, err := c.eventsOn(otherNamespace, tenantPagesA, "TenantPagesKeysIgnored"); err != nil || len(events) != 0 {
			t.Errorf("the ConfigMap of the other namespace was read: %v (%v)", events, err)
		}
		if got := c.pageIs(tenantHostA, "TENANT-A-V1 status=", "GLOBAL"); got != "" {
			t.Errorf("the owner: %s", got)
		}
	})

	step("with the switch off, the tenant files, the ledger and the Jobs are removed", func(t *testing.T) {
		if len(c.tenantFiles(t)) == 0 {
			t.Fatal("no tenant files before the switch is turned off")
		}
		c.edit(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.ResponsePages.AllowTenantConfigMaps = false })
		for _, host := range []string{tenantHostA, tenantHostB} {
			eventually(t, afterASync, host+" serves the global page", func() string {
				return c.pageIs(host, "GLOBAL-V1 status=", "TENANT", "FOREIGN")
			})
		}
		eventually(t, soon, "the tenant files are gone", func() string {
			if files := c.tenantFiles(t); len(files) != 0 {
				return fmt.Sprintf("the routes ConfigMap still has %v", keys(files))
			}
			return ""
		})
		eventually(t, soon, "the ledger is gone", func() string {
			var cm corev1.ConfigMap
			err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: proxyNamespace, Name: tenantLedgerName}, &cm)
			if apierrors.IsNotFound(err) {
				return ""
			}
			return fmt.Sprintf("the ledger is still there (%v)", err)
		})
		eventually(t, soon, "the check Jobs of tenant pages are gone", func() string {
			if jobs := c.tenantCheckJobs(t); len(jobs) != 0 {
				return fmt.Sprintf("the Jobs %v are still there", jobs)
			}
			return ""
		})
		eventually(t, soon, "the pick is told to be unused", func() string {
			return c.warned(appsNamespace, "tenant-a", "ResponsePagesConfigMapNotAllowed")
		})
		eventually(t, soon, "the proxy is ready", c.ready)
		if got := c.pageIs(pagesHostGlobal, "GLOBAL-V1 status=", "TENANT"); got != "" {
			t.Errorf("the global host: %s", got)
		}
		// The ConfigMaps of the tenants are theirs and stay.
		for _, name := range []string{tenantPagesA, tenantPagesB} {
			if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: appsNamespace, Name: name}, &corev1.ConfigMap{}); err != nil {
				t.Errorf("the ConfigMap %s: %v", name, err)
			}
		}
	})
}
