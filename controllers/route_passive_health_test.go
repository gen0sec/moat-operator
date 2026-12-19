package controllers

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const (
	phFailures = annPrefix + "passive-health-max-connect-failures"
	phSeconds  = annPrefix + "passive-health-ejection-seconds"
)

func TestParseAnnotations_PassiveHealth(t *testing.T) {
	cases := []struct {
		name     string
		ann      map[string]string
		failures *int32
		secs     *int32
		refused  []string
	}{
		{"nothing", map[string]string{}, nil, nil, nil},
		{"both", map[string]string{phFailures: "5", phSeconds: "60"}, ptr(int32(5)), ptr(int32(60)), nil},
		{"zero failures is off", map[string]string{phFailures: "0"}, ptr(int32(0)), nil, nil},
		{"space", map[string]string{phFailures: " 4 ", phSeconds: "\t30\n"}, ptr(int32(4)), ptr(int32(30)), nil},
		{"seconds upper bound", map[string]string{phSeconds: "86400"}, nil, ptr(int32(86400)), nil},
		{"seconds lower bound", map[string]string{phSeconds: "1"}, nil, ptr(int32(1)), nil},
		{"seconds zero", map[string]string{phSeconds: "0"}, nil, nil, []string{phSeconds}},
		{"seconds over", map[string]string{phSeconds: "86401"}, nil, nil, []string{phSeconds}},
		{"failures negative", map[string]string{phFailures: "-1"}, nil, nil, []string{phFailures}},
		{"failures not a number", map[string]string{phFailures: "three"}, nil, nil, []string{phFailures}},
		{"failures too large", map[string]string{phFailures: "99999999999"}, nil, nil, []string{phFailures}},
		{"empty", map[string]string{phSeconds: ""}, nil, nil, []string{phSeconds}},
		{"fraction", map[string]string{phSeconds: "1.5"}, nil, nil, []string{phSeconds}},
		{"a bad knob leaves the other", map[string]string{phFailures: "2", phSeconds: "soon"}, ptr(int32(2)), nil, []string{phSeconds}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseAnnotations(tc.ann)
			same := func(a, b *int32) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
			if !same(got.passiveHealth.maxConnectFailures, tc.failures) || !same(got.passiveHealth.ejectionSeconds, tc.secs) {
				t.Errorf("passiveHealth is %+v, want failures %v seconds %v", got.passiveHealth, tc.failures, tc.secs)
			}
			if len(got.passiveHealthRefused) != len(tc.refused) {
				t.Fatalf("refused is %q, want one entry for each of %q", got.passiveHealthRefused, tc.refused)
			}
			for i, key := range tc.refused {
				if !strings.Contains(got.passiveHealthRefused[i], key) {
					t.Errorf("refused[%d] is %q, want it to name %q", i, got.passiveHealthRefused[i], key)
				}
			}
		})
	}
}

func TestRender_PassiveHealthAnnotationsOnAnIngress(t *testing.T) {
	both := annotated(ingressIn("zzz", "both", "both.example.com", "/"), "passive-health-max-connect-failures", "5", "passive-health-ejection-seconds", "60")
	one := annotated(ingressIn("zzz", "one", "one.example.com", "/"), "passive-health-ejection-seconds", "90")
	off := annotated(ingressIn("zzz", "off", "off.example.com", "/"), "passive-health-max-connect-failures", "0")
	rx := annotated(ingressIn("zzz", "rx", "rx.example.com", "/v[0-9]+"), "use-regex", "true", "passive-health-max-connect-failures", "2")
	control := ingressIn("zzz", "control", "control.example.com", "/")
	rendered, events := renderIngressesWith(t, "cluster.local", both, one, off, rx, control)
	doc := parseV2(t, rendered)

	ph := doc.Hosts["both.example.com"].Paths["/"].PassiveHealth
	if ph == nil || ph.MaxConnectFailures == nil || *ph.MaxConnectFailures != 5 || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 60 {
		t.Errorf("both: %+v\n%s", ph, rendered)
	}
	ph = doc.Hosts["one.example.com"].Paths["/"].PassiveHealth
	if ph == nil || ph.MaxConnectFailures != nil || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 90 {
		t.Errorf("one knob: %+v, want only ejection_secs 90\n%s", ph, rendered)
	}
	ph = doc.Hosts["off.example.com"].Paths["/"].PassiveHealth
	if ph == nil || ph.MaxConnectFailures == nil || *ph.MaxConnectFailures != 0 || ph.EjectionSeconds != nil {
		t.Errorf("off: %+v, want max_connect_failures 0 alone\n%s", ph, rendered)
	}
	for key, route := range doc.Hosts["rx.example.com"].Paths {
		if route.PassiveHealth == nil || route.PassiveHealth.MaxConnectFailures == nil || *route.PassiveHealth.MaxConnectFailures != 2 {
			t.Errorf("regex route %q: %+v\n%s", key, route.PassiveHealth, rendered)
		}
	}
	if r := doc.Hosts["control.example.com"].Paths["/"]; r.PassiveHealth != nil {
		t.Errorf("unannotated route has passive_health %+v", r.PassiveHealth)
	}
	if n := strings.Count(rendered, "passive_health:"); n != 4 {
		t.Errorf("passive_health written %d times, want 4:\n%s", n, rendered)
	}
	if w := eventsOf(events, "InvalidRouteSetting"); len(w) != 0 {
		t.Errorf("events: %v, want none", w)
	}
}

func TestRender_APassiveHealthValueThatCannotBeReadIsRefused(t *testing.T) {
	bad := annotated(ingressIn("zzz", "bad", "bad.example.com", "/"),
		"passive-health-max-connect-failures", "2", "passive-health-ejection-seconds", "86401")
	worse := annotated(ingressIn("zzz", "worse", "worse.example.com", "/"), "passive-health-max-connect-failures", "-3")
	rendered, events := renderIngressesWith(t, "cluster.local", bad, worse)
	doc := parseV2(t, rendered)

	ph := doc.Hosts["bad.example.com"].Paths["/"].PassiveHealth
	if ph == nil || ph.MaxConnectFailures == nil || *ph.MaxConnectFailures != 2 || ph.EjectionSeconds != nil {
		t.Errorf("bad: %+v, want the good knob alone\n%s", ph, rendered)
	}
	if r := doc.Hosts["worse.example.com"].Paths["/"]; r.PassiveHealth != nil {
		t.Errorf("worse: %+v, want none", r.PassiveHealth)
	}
	w := eventsOf(events, "InvalidRouteSetting")
	if len(w) != 2 {
		t.Fatalf("events: %v, want two Warning InvalidRouteSetting", w)
	}
	if !strings.Contains(w[0], "Warning") || !strings.Contains(w[0], "passive-health-ejection-seconds") || !strings.Contains(w[0], `"86401"`) {
		t.Errorf("event %q does not name the annotation and its value", w[0])
	}
}

func TestRender_PassthroughHostTakesNoPassiveHealth(t *testing.T) {
	pt := annotated(ingressIn("zzz", "pt", "pt.example.com", "/"),
		"ssl-passthrough", "true", "passive-health-max-connect-failures", "9", "passive-health-ejection-seconds", "10")
	rendered, _ := renderIngressesWith(t, "cluster.local", pt)
	parseV2(t, rendered)
	if strings.Contains(rendered, "passive_health") {
		t.Errorf("a passthrough host says passive_health:\n%s", rendered)
	}
}

// Synapse layers each knob on its own, so a route that sets one leaves the
// other to the proxy default, and the default stays at the top.
func TestRouteDefaults_APassiveHealthAnnotationBeatsTheDefaultPerKnob(t *testing.T) {
	defaults := &synapsev1alpha1.RouteDefaultsSpec{PassiveHealth: &synapsev1alpha1.PassiveHealthSpec{
		MaxConnectFailures: ptr(int32(5)), EjectionSeconds: ptr(int32(60))}}
	rendered, doc := proxyRoutes(t, defaults,
		publicIngress("slow", "slow.example.com", "/", "passive-health-ejection-seconds", "300"),
		publicIngress("off", "off.example.com", "/", "passive-health-max-connect-failures", "0"),
		publicIngress("plain", "plain.example.com", "/"))
	if top := doc.PassiveHealth; top == nil || *top.MaxConnectFailures != 5 || *top.EjectionSeconds != 60 {
		t.Errorf("top-level passive_health %+v, want the default 5 and 60\n%s", top, rendered)
	}
	ph := doc.Hosts["slow.example.com"].Paths["/"].PassiveHealth
	if ph == nil || ph.MaxConnectFailures != nil || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 300 {
		t.Errorf("slow: %+v, want ejection_secs 300 alone\n%s", ph, rendered)
	}
	ph = doc.Hosts["off.example.com"].Paths["/"].PassiveHealth
	if ph == nil || ph.MaxConnectFailures == nil || *ph.MaxConnectFailures != 0 || ph.EjectionSeconds != nil {
		t.Errorf("off: %+v, want max_connect_failures 0 alone\n%s", ph, rendered)
	}
	if r := doc.Hosts["plain.example.com"].Paths["/"]; r.PassiveHealth != nil {
		t.Errorf("plain route has passive_health %+v, want it inherited", r.PassiveHealth)
	}
}

func TestProxyGateway_PassiveHealthAnnotations(t *testing.T) {
	plain := annotatedRoute("plain", "a.example.com", false, phFailures, "4", phSeconds, "45")
	expr := annotatedRoute("expr", "b.example.com", true, phSeconds, "120")
	bad := annotatedRoute("bad", "c.example.com", false, phFailures, "many", phSeconds, "20")
	quiet := annotatedRoute("quiet", "d.example.com", false)
	doc, st := translated(t, plain, expr, bad, quiet)

	ph := onlyRoute(t, doc, "a.example.com").PassiveHealth
	if ph == nil || ph.MaxConnectFailures == nil || *ph.MaxConnectFailures != 4 || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 45 {
		t.Errorf("plain: %+v", ph)
	}
	ph = onlyRoute(t, doc, "b.example.com").PassiveHealth
	if ph == nil || ph.MaxConnectFailures != nil || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 120 {
		t.Errorf("expression route: %+v, want ejection_secs 120 alone", ph)
	}
	ph = onlyRoute(t, doc, "c.example.com").PassiveHealth
	if ph == nil || ph.MaxConnectFailures != nil || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 20 {
		t.Errorf("bad: %+v, want the good knob alone", ph)
	}
	if r := onlyRoute(t, doc, "d.example.com"); r.PassiveHealth != nil {
		t.Errorf("quiet route has passive_health %+v", r.PassiveHealth)
	}
	evs := st.annotationEvents[types.NamespacedName{Namespace: "apps", Name: "bad"}]
	if len(evs) != 1 || evs[0].reason != "InvalidRouteSetting" || !strings.Contains(evs[0].message, "passive-health-max-connect-failures") {
		t.Errorf("events for the bad route: %+v, want one InvalidRouteSetting naming the annotation", evs)
	}
}

func TestRender_TheOlderModesHTTPRouteTakesPassiveHealth(t *testing.T) {
	one := []gwv1.HTTPRouteRule{{BackendRefs: []gwv1.HTTPBackendRef{backendRef("", "api")}}}
	t.Run("set", func(t *testing.T) {
		rendered, events := renderOlderModeGateway(t, olderModeGateway(one, map[string]string{phFailures: "6", phSeconds: "15"}))
		ph := parseV2(t, rendered).Hosts["gw.example.com"].Paths["/"].PassiveHealth
		if ph == nil || ph.MaxConnectFailures == nil || *ph.MaxConnectFailures != 6 || ph.EjectionSeconds == nil || *ph.EjectionSeconds != 15 {
			t.Errorf("passive_health %+v\n%s", ph, rendered)
		}
		if w := eventsOf(events, "InvalidRouteSetting"); len(w) != 0 {
			t.Errorf("events: %v", w)
		}
	})
	t.Run("garbage warns", func(t *testing.T) {
		rendered, events := renderOlderModeGateway(t, olderModeGateway(one, map[string]string{phSeconds: "0"}))
		if strings.Contains(rendered, "passive_health") {
			t.Errorf("passive_health written:\n%s", rendered)
		}
		if w := eventsOf(events, "InvalidRouteSetting"); len(w) != 1 || !strings.Contains(w[0], "Warning") {
			t.Errorf("events: %v, want one Warning InvalidRouteSetting", w)
		}
	})
}
