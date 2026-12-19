//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// Custom response pages, served by Synapse 0.8.11: the global pages of
// spec.responsePages, a page set a host picks with an annotation, an edit of
// a template that reaches the proxy without a roll, and a template the
// configuration check refuses, which leaves the accepted set in place.

const (
	pagesConfigMap  = "edge-pages"
	pagesHostGlobal = "pages-global.e2e.test"
	pagesHostSet    = "pages-set.e2e.test"
	// A Service with no pod behind it: the proxy answers its own error page.
	deadBackend = "dead"

	acceptedPages = "edge-response-pages"
)

// pagesData is the ConfigMap of the templates. The marker names the edit.
func pagesData(globalMarker string) map[string]string {
	return map[string]string{
		"error.html":        "<p>GLOBAL-" + globalMarker + " status={{ status }}</p>",
		"strict-error.html": "<p>STRICT-V1 status={{ status }}</p>",
	}
}

// deadService is a Service whose selector matches no pod.
func deadService() *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: appsNamespace, Name: deadBackend},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": deadBackend},
			Ports:    []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080)}},
		},
	}
}

// setPages replaces the templates of the pages ConfigMap.
func (c *cluster) setPages(t *testing.T, data map[string]string) {
	t.Helper()
	var cm corev1.ConfigMap
	if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: proxyNamespace, Name: pagesConfigMap}, &cm); err != nil {
		t.Fatal(err)
	}
	cm.Data = data
	if err := c.k8s.Update(c.ctx, &cm); err != nil {
		t.Fatal(err)
	}
}

// pageIs reports "" when the page of host is an error page whose body has
// want, and none of the strings in not.
func (c *cluster) pageIs(host, want string, not ...string) string {
	a, err := c.get("http", host)
	if err != nil {
		return err.Error()
	}
	if a.status < 500 {
		return fmt.Sprintf("answered %d, want an error", a.status)
	}
	if !strings.Contains(a.body, want) {
		return fmt.Sprintf("the body is %q, want %q", a.body, want)
	}
	for _, n := range not {
		if strings.Contains(a.body, n) {
			return fmt.Sprintf("the body is %q, it has %q", a.body, n)
		}
	}
	if strings.Contains(a.body, "{{") {
		return fmt.Sprintf("the body is %q: the template was not rendered", a.body)
	}
	return ""
}

// restarts is the number of restarts of every container of the proxy's pods.
func (c *cluster) restarts(t *testing.T) int32 {
	t.Helper()
	var list corev1.PodList
	if err := c.k8s.List(c.ctx, &list, client.InNamespace(proxyNamespace), client.MatchingLabels{proxyLabel: proxyKey.Name}); err != nil {
		t.Fatal(err)
	}
	var n int32
	for _, p := range list.Items {
		for _, s := range p.Status.ContainerStatuses {
			n += s.RestartCount
		}
	}
	return n
}

// pageFiles is the data of the ConfigMap name in the proxy's namespace.
func (c *cluster) pageFiles(t *testing.T, name string) map[string]string {
	t.Helper()
	var cm corev1.ConfigMap
	if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: proxyNamespace, Name: name}, &cm); err != nil {
		t.Fatal(err)
	}
	return cm.Data
}

func TestSynapse0811ResponsePages(t *testing.T) {
	c := newCluster(t)
	step := func(name string, run func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, run) {
			t.FailNow()
		}
	}
	var uids []types.UID
	var restarts int32

	step("the global page and a page set are served", func(t *testing.T) {
		c.startRoutedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
			c.create(t, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: proxyNamespace, Name: pagesConfigMap},
				Data:       pagesData("V1"),
			}, deadService())
			s.ResponsePages = &synapsev1alpha1.ResponsePagesSpec{
				ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: pagesConfigMap},
				Error:        &synapsev1alpha1.ResponsePage{HTML: "error.html"},
				Sets: []synapsev1alpha1.ResponsePageSet{{
					Name:  "strict",
					Error: &synapsev1alpha1.ResponsePage{HTML: "strict-error.html"},
				}},
			}
		})
		global := ingress("global", className, pagesHostGlobal, deadBackend)
		set := ingress("set", className, pagesHostSet, deadBackend)
		set.Annotations = map[string]string{"synapse.gen0sec.com/response-pages": "strict"}
		c.create(t, global, set)
		eventually(t, afterASync, "the proxy becomes ready", c.ready)

		eventually(t, afterASync, "the global page is served", func() string {
			return c.pageIs(pagesHostGlobal, "GLOBAL-V1 status=", "STRICT")
		})
		eventually(t, afterASync, "the host with the set is served the set's page", func() string {
			return c.pageIs(pagesHostSet, "STRICT-V1 status=", "GLOBAL")
		})
		// The status of the template is the status of the response.
		a, err := c.get("http", pagesHostGlobal)
		if err != nil || !strings.Contains(a.body, fmt.Sprintf("status=%d", a.status)) {
			t.Errorf("the body %q does not name the status %d (%v)", a.body, a.status, err)
		}
		files := c.routesFiles(t)
		if files["page.global.error.html"] == "" {
			t.Errorf("the routes ConfigMap has no page.global.error.html: %v", keys(files))
		}
		if pages := c.pageFiles(t, acceptedPages); pages["index.json"] == "" {
			t.Errorf("the accepted copy has no index: %v", keys(pages))
		}
		uids, restarts = c.pods(t), c.restarts(t)
	})

	step("an edited template reaches the proxy without a roll", func(t *testing.T) {
		c.setPages(t, pagesData("V2"))
		eventually(t, afterASync, "the edited page is served", func() string {
			return c.pageIs(pagesHostGlobal, "GLOBAL-V2 status=", "GLOBAL-V1")
		})
		if got := c.pageIs(pagesHostSet, "STRICT-V1 status="); got != "" {
			t.Errorf("the page set of the other host changed: %s", got)
		}
		if got := fmt.Sprint(c.pods(t)); got != fmt.Sprint(uids) {
			t.Errorf("the pods are %s, were %v: the edit rolled them", got, uids)
		}
		if got := c.restarts(t); got != restarts {
			t.Errorf("the containers restarted %d times, were %d", got, restarts)
		}
	})

	step("a template the check refuses leaves the accepted set in place", func(t *testing.T) {
		broken := pagesData("V3")
		broken["error.html"] = "<p>BROKEN-V3 {{ status </p>"
		c.setPages(t, broken)
		eventually(t, soon, "the refusal is reported", func() string {
			reason, _ := c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reasonCheckFailed)
			return reason
		})
		if r, err := c.verdict(); err != nil || r != synapsev1alpha1.ConfigCheckFailed {
			t.Errorf("status.configCheck.result is %q (%v), want Failed", r, err)
		}
		// The accepted set is served for as long as the refusal lasts.
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if got := c.pageIs(pagesHostGlobal, "GLOBAL-V2 status=", "BROKEN"); got != "" {
				t.Fatalf("after a refused edit: %s", got)
			}
			time.Sleep(3 * time.Second)
		}
		for name, content := range c.pageFiles(t, acceptedPages) {
			if strings.Contains(content, "BROKEN") {
				t.Errorf("the accepted copy holds the refused template in %s", name)
			}
		}
		if content := c.routesFiles(t)["page.global.error.html"]; strings.Contains(content, "BROKEN") || !strings.Contains(content, "GLOBAL-V2") {
			t.Errorf("the routes ConfigMap holds %q, want the accepted GLOBAL-V2", content)
		}
		if got := fmt.Sprint(c.pods(t)); got != fmt.Sprint(uids) || c.restarts(t) != restarts {
			t.Errorf("a refused edit moved the pods: %s, restarts %d", got, c.restarts(t))
		}

		// A good edit lands afterwards.
		c.setPages(t, pagesData("V4"))
		eventually(t, afterASync, "the corrected page is served", func() string {
			return c.pageIs(pagesHostGlobal, "GLOBAL-V4 status=", "BROKEN")
		})
		eventually(t, soon, "the proxy is valid again", func() string {
			reason, _ := c.hasCondition(conditionConfigValid, metav1.ConditionTrue, "Rendered")
			return reason
		})
	})
}

// routesFiles is the data of the routes ConfigMap.
func (c *cluster) routesFiles(t *testing.T) map[string]string {
	t.Helper()
	return c.pageFiles(t, routesConfigMap)
}

func keys(m map[string]string) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}
