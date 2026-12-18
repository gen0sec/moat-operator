package controllers

import (
	"context"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// routeAt adds an Ingress for host and path, handed to the proxy through its
// own class.
func (e *proxyEnv) routeAt(p *synapsev1alpha1.SynapseProxy, name, host, path string) {
	e.t.Helper()
	class := e.ns + "-class"
	var ic networkingv1.IngressClass
	if err := e.k8s.Get(e.ctx, client.ObjectKey{Name: class}, &ic); err != nil {
		e.create(classFor(class, p))
	}
	ing := routedIngress(name, &class, host)
	ing.Namespace = e.ns
	prefix := networkingv1.PathTypePrefix
	ing.Spec.Rules[0].HTTP.Paths[0].Path = path
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = &prefix
	e.create(ing)
}

// refuseChange has Synapse refuse what was added since the routes went live.
func (e *proxyEnv) refuseChange(p *synapsev1alpha1.SynapseProxy, message string) {
	e.t.Helper()
	job := e.checkRoutes(p)
	e.ran(job, 1, message)
	e.renderRoutes(p)
	e.reloaded(p)
}

// refusalEvents are the RoutesChangeRefused events, by object.
func refusalEvents(o *objEvents) []string { return o.reason(ReasonRoutesChangeRefused) }

func TestBlame_AChangedObjectIsWarnedAndAnUntouchedOneOnTheSameHostIsNot(t *testing.T) {
	e, p, _ := liveRoutes(t)
	objs := &objEvents{}
	e.routes.Recorder = objs
	e.routeAt(p, "fresh", "shop.example.com", "/fresh")
	e.refuseChange(p, "error: routes: the secret check text\n")

	got := refusalEvents(objs)
	if len(got) != 1 || !strings.HasPrefix(got[0], e.ns+"/fresh ") {
		t.Fatalf("RoutesChangeRefused events = %v, want one on fresh", got)
	}
	if strings.Contains(got[0], "shop.example.com") == false {
		t.Errorf("the event does not name the object's host: %s", got[0])
	}
	if !strings.Contains(got[0], ConditionRoutesValid) {
		t.Errorf("the event does not point to %s: %s", ConditionRoutesValid, got[0])
	}
	for _, ev := range objs.got {
		if !strings.Contains(ev, " "+ReasonRoutesChangeRefused+" ") {
			continue
		}
		if strings.Contains(ev, "secret check text") || strings.Contains(ev, "error:") {
			t.Errorf("the check's text reached an object: %s", ev)
		}
	}
	for _, ev := range objs.got {
		if strings.HasPrefix(ev, e.ns+"/shop-example-com ") && strings.Contains(ev, ReasonRoutesChangeRefused) {
			t.Errorf("an untouched object was warned: %s", ev)
		}
	}
}

func TestBlame_ChangesRefusedTogetherAreAllWarned(t *testing.T) {
	e, p, _ := liveRoutes(t)
	objs := &objEvents{}
	e.routes.Recorder = objs
	e.routeAt(p, "one", "one.example.com", "/")
	e.routeAt(p, "two", "two.example.com", "/")
	e.refuseChange(p, "error: x\n")

	got := strings.Join(refusalEvents(objs), "\n")
	for _, n := range []string{"/one ", "/two "} {
		if !strings.Contains(got, e.ns+n) {
			t.Errorf("no RoutesChangeRefused for %s in:\n%s", n, got)
		}
	}
	if strings.Contains(got, "shop-example-com") {
		t.Errorf("the untouched object was warned:\n%s", got)
	}
}

func TestBlame_TheWarningIsNotRepeated(t *testing.T) {
	e, p, _ := liveRoutes(t)
	objs := &objEvents{}
	e.routes.Recorder = objs
	e.routeAt(p, "fresh", "fresh.example.com", "/")
	e.refuseChange(p, "error: x\n")
	e.renderRoutes(p)
	e.renderRoutes(p)
	e.reconcile(p)
	e.renderRoutes(p)
	if got := refusalEvents(objs); len(got) != 1 {
		t.Errorf("RoutesChangeRefused events = %v, want exactly one", got)
	}
}

func TestBlame_ARefusalOfTheRoutesInUseWarnsNoObject(t *testing.T) {
	e, p, first := liveRoutes(t)
	objs := &objEvents{}
	e.routes.Recorder = objs
	e.setLevel(p, "debug")
	e.renderRoutes(p)
	second := e.newRoutesJob(first)
	e.renderRoutes(p)
	e.ran(second, 1, "error: the certificates do not fit\n")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Reason != ReasonRoutesInUseRefused {
		t.Fatalf("the test premise is wrong: %+v", rc)
	}
	if got := refusalEvents(objs); len(got) != 0 {
		t.Errorf("the routes in use were refused, and objects were warned: %v", got)
	}
}

func TestBlame_AConflictEmitsNothing(t *testing.T) {
	e, p, _ := liveRoutes(t)
	objs := &objEvents{}
	e.routes.Recorder = objs
	e.routeAt(p, "fresh", "fresh.example.com", "/")
	job := e.checkRoutes(p)
	e.ran(job, 1, "error: x\n")
	watching, err := client.NewWithWatch(apiServer(t), client.Options{Scheme: proxyTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	e.routes.Client = interceptor.NewClient(watching, interceptor.Funcs{
		SubResourcePatch: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
			return apierrors.NewConflict(schema.GroupResource{Group: "synapse.gen0sec.com", Resource: "synapseproxies"}, obj.GetName(), nil)
		},
	})
	res, err := e.routes.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)})
	if err != nil || !res.Requeue {
		t.Fatalf("premise: want a requeue on the Conflict, got %+v, %v", res, err)
	}
	if got := refusalEvents(objs); len(got) != 0 {
		t.Errorf("a verdict that was not recorded warned objects: %v", got)
	}
}

func TestBlame_AnHTTPRouteIsWarned(t *testing.T) {
	if !gatewayAPIServed(t) {
		t.Skip("the test API server is too old for the Gateway API's CRDs")
	}
	e, p, _ := liveRoutes(t)
	objs := &objEvents{}
	e.routes.Recorder = objs
	e.routes.GatewayAPI = true

	class := gwClass(e.ns, e.ns, "edge")
	class.Generation = 0
	e.create(&class)
	gw := gateway(e.ns, "web", httpListener("http", 80, "gw.example.com"))
	gw.Generation, gw.Spec.GatewayClassName = 0, gwv1.ObjectName(e.ns)
	e.create(&gw)
	rule := gwv1.HTTPRouteRule{}
	rule.BackendRefs = []gwv1.HTTPBackendRef{backendRef(e.ns, "svc")}
	rt := httpRoute("fresh", []string{"gw.example.com"}, rule)
	rt.Generation, rt.CreationTimestamp, rt.Namespace = 0, metav1.Time{}, e.ns
	rt.Spec.ParentRefs = []gwv1.ParentReference{{Namespace: ptr(gwv1.Namespace(e.ns)), Name: "web"}}
	e.create(&rt)
	e.create(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "svc"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080)}}},
	})
	e.refuseChange(p, "error: x\n")

	got := refusalEvents(objs)
	if len(got) != 1 || !strings.HasPrefix(got[0], e.ns+"/fresh ") || !strings.Contains(got[0], "gw.example.com") {
		t.Errorf("RoutesChangeRefused events = %v, want one on the HTTPRoute fresh", got)
	}
}

func TestBlame_MoreThanTwentyChangedObjectsWarnNone(t *testing.T) {
	for n, wantWarned := range map[int]int{20: 20, 21: 0} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			e, p, _ := liveRoutes(t)
			objs := &objEvents{}
			e.routes.Recorder = objs
			for i := 0; i < n; i++ {
				e.routeAt(p, fmt.Sprintf("o%02d", i), fmt.Sprintf("o%02d.example.com", i), "/")
			}
			e.refuseChange(p, "error: x\n")
			if got := refusalEvents(objs); len(got) != wantWarned {
				t.Errorf("%d changed objects: %d warned, want %d", n, len(got), wantWarned)
			}
		})
	}
}
