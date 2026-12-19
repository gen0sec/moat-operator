package controllers

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

var tenantWatchRuns atomic.Int64

// verdictChecker passes every check but a tenant pages check, whose verdict
// the test sets.
type verdictChecker struct{ tenant atomic.Int32 }

func (c *verdictChecker) Check(_ context.Context, in checkInput) (checkResult, error) {
	if in.Part == proxyPartTenantPagesCheck && c.tenant.Load() == 0 {
		return checkResult{State: checkFailed, Message: "refused"}, nil
	}
	return checkResult{State: checkPassed}, nil
}

// tenantManager runs both controllers of a proxy in a manager against a real
// API server. The route controller's reader is the manager's cache, whose
// indexes the mapping needs.
func tenantManager(t *testing.T, checker Checker) (*SynapseRouteReconciler, client.Client, context.Context) {
	t.Helper()
	cfg := apiServer(t)
	scheme := proxyTestScheme(t)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: ptr(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	routes := &SynapseRouteReconciler{Client: mgr.GetClient(), ClusterDomain: "cluster.local", Checker: checker}
	if err := routes.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&SynapseProxyReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return routes, k8s, ctx
}

func tenantIngress(ns, name, host, class, cm string) *networkingv1.Ingress {
	ing := routedIngress(name, ptr(class), host)
	ing.Namespace = ns
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = ptr(networkingv1.PathTypePrefix)
	ing.Annotations = map[string]string{tenantAnnotation: cm}
	return ing
}

func mapped(reqs []reconcile.Request) []string {
	var out []string
	for _, r := range reqs {
		out = append(out, r.String())
	}
	return out
}

// ofNamespace keeps the requests for proxies of ns: the API server is shared
// with other tests, and the proxies they leave are of no interest here.
func ofNamespace(reqs []reconcile.Request, ns string) []reconcile.Request {
	var out []reconcile.Request
	for _, r := range reqs {
		if r.Namespace == ns {
			out = append(out, r)
		}
	}
	return out
}

// The mapping is read from the manager's cache, which learns of an object a
// moment after it is written.
func eventuallyMaps(t *testing.T, r *SynapseRouteReconciler, ns string, cm *corev1.ConfigMap, want []string) {
	t.Helper()
	eventually(t, "the mapping of ConfigMap "+cm.Name, func() string {
		got := mapped(ofNamespace(r.tenantPageReaders(context.Background(), cm), ns))
		if fmt.Sprint(got) != fmt.Sprint(want) {
			return fmt.Sprintf("maps to %v, want %v", got, want)
		}
		return ""
	})
}

func TestTenantPageReaders_MapOnlyAClaimedConfigMapToTheProxiesThatAllowIt(t *testing.T) {
	r, k8s, ctx := tenantManager(t, &verdictChecker{})
	ns := fmt.Sprintf("tenant-map-%d", tenantWatchRuns.Add(1))
	create := func(obj client.Object) {
		t.Helper()
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
		}
	}
	create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	on := testProxy(ns, "on")
	on.UID = ""
	withTenants(synapsev1alpha1.ConfigCheckIfPossible)(&on.Spec)
	create(on)
	off := testProxy(ns, "off")
	off.UID = ""
	create(off)
	create(tenantIngress(ns, "shop", "shop.example.com", ns, "claimed"))

	cm := func(name string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	}
	// The ConfigMap is made after the Ingress that names it.
	create(cm("claimed"))
	create(cm("unrelated"))
	eventuallyMaps(t, r, ns, cm("claimed"), []string{ns + "/on"})
	eventuallyMaps(t, r, ns, cm("unrelated"), nil)
	eventuallyMaps(t, r, ns, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "elsewhere", Name: "claimed"}}, nil)
}

func TestTenantPageReaders_MapNothingWithTheSwitchOffEverywhere(t *testing.T) {
	r, k8s, ctx := tenantManager(t, &verdictChecker{})
	ns := fmt.Sprintf("tenant-map-%d", tenantWatchRuns.Add(1))
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}},
		func() client.Object { p := testProxy(ns, "off"); p.UID = ""; return p }(),
		tenantIngress(ns, "shop", "shop.example.com", ns, "claimed"),
	} {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the Ingress is cached", func() string {
		var ing networkingv1.Ingress
		if err := r.Get(ctx, client.ObjectKey{Namespace: ns, Name: "shop"}, &ing); err != nil {
			return err.Error()
		}
		return ""
	})
	eventuallyMaps(t, r, ns, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "claimed"}}, nil)
}

func TestTenantPageReaders_FollowAnHTTPRouteThatNamesTheConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{synapsev1alpha1.AddToScheme, gwv1.Install, networkingv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	on := testProxy("ns", "on")
	withTenants(synapsev1alpha1.ConfigCheckIfPossible)(&on.Spec)
	route := &gwv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "r", Annotations: map[string]string{tenantAnnotation: "claimed"}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(on, route).
		WithIndex(&networkingv1.Ingress{}, ingressTenantPagesIndex, tenantPagesIndexer).
		WithIndex(&gwv1.HTTPRoute{}, httpRouteTenantPagesIndex, tenantPagesIndexer).Build()
	r := &SynapseRouteReconciler{Client: c, GatewayAPI: true}
	cm := func(name string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}}
	}
	if got := mapped(r.tenantPageReaders(context.Background(), cm("claimed"))); fmt.Sprint(got) != "[ns/on]" {
		t.Errorf("claimed maps to %v", got)
	}
	if got := mapped(r.tenantPageReaders(context.Background(), cm("unrelated"))); len(got) != 0 {
		t.Errorf("unrelated maps to %v", got)
	}
}

func TestTenantPageReaders_IgnoreHTTPRoutesWhileTheGatewayAPIIsOff(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{synapsev1alpha1.AddToScheme, gwv1.Install, networkingv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	on := testProxy("ns", "on")
	withTenants(synapsev1alpha1.ConfigCheckIfPossible)(&on.Spec)
	route := &gwv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "r", Annotations: map[string]string{tenantAnnotation: "claimed"}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(on, route).
		WithIndex(&networkingv1.Ingress{}, ingressTenantPagesIndex, tenantPagesIndexer).
		WithIndex(&gwv1.HTTPRoute{}, httpRouteTenantPagesIndex, tenantPagesIndexer).Build()
	r := &SynapseRouteReconciler{Client: c}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "claimed"}}
	if got := mapped(r.tenantPageReaders(context.Background(), cm)); len(got) != 0 {
		t.Errorf("maps to %v with the Gateway API off", got)
	}
}

// A refused set stays refused until the tenant edits it: the check is not
// repeated while the ConfigMap is as it was. When the edit comes, nothing but
// the ConfigMap changes, and the set must still reach the routes.
func TestTenantPages_AnEditAfterARefusalIsChecked(t *testing.T) {
	checker := &verdictChecker{}
	_, k8s, ctx := tenantManager(t, checker)
	e := newProxyEnv(t)
	e.k8s = k8s
	e.globalPages()
	p := e.proxy(withTenants(synapsev1alpha1.ConfigCheckIfPossible))
	create := func(obj client.Object) {
		t.Helper()
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	create(classFor(e.ns, p))
	create(tenantIngress(e.ns, "shop", "shop.example.com", e.ns, "tenant"))
	e.tenantCM("tenant", page("<p>{{ nope"))

	eventually(t, "the set is refused", func() string {
		if l := e.ledger(p); l[e.ns+"/tenant"].Result != tenantFailed {
			return fmt.Sprintf("ledger is %+v", l)
		}
		return ""
	})

	checker.tenant.Store(1)
	e.setTenantCM("tenant", page("<p>fixed</p>"))
	eventually(t, "the edited set is checked and passes", func() string {
		if l := e.ledger(p); l[e.ns+"/tenant"].Result != tenantPassed {
			return fmt.Sprintf("ledger is %+v", l)
		}
		return ""
	})
	eventually(t, "the set is rendered", func() string {
		if anyValueHas(e.liveRoutesData(p), "fixed") {
			return ""
		}
		return "no rendered file holds the edited template"
	})
}
