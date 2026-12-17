package controllers

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func (e *proxyEnv) setRoutesCheck(p *synapsev1alpha1.SynapseProxy, rc *synapsev1alpha1.RoutesCheckStatus) {
	e.t.Helper()
	p.Status.RoutesCheck = rc
	if err := e.k8s.Status().Update(e.ctx, p); err != nil {
		e.t.Fatal(err)
	}
}

// A reconcile that read the proxy before the Passed verdict was written
// still sees the pending hold, and must not clear the newer verdict.
func TestRecordRoutesCheck_AStaleReadDoesNotClearANewerVerdict(t *testing.T) {
	e := newProxyEnv(t)
	p := e.proxy()
	e.setRoutesCheck(p, &synapsev1alpha1.RoutesCheckStatus{Hash: "h", Reason: ReasonCheckConfigNotRun})
	stale := p.DeepCopy()
	e.setRoutesCheck(p, &synapsev1alpha1.RoutesCheckStatus{Hash: "h", Result: synapsev1alpha1.ConfigCheckPassed})

	err := e.routes.recordRoutesCheck(e.ctx, stale, &routesGate{Record: true})
	if !apierrors.IsConflict(err) {
		t.Fatalf("want a Conflict from the patch of a stale read, got %v", err)
	}
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("the newer Passed verdict was overwritten: %+v", rc)
	}
}

// The control: from a current read, clearing a verdict that no longer
// applies is still written.
func TestRecordRoutesCheck_ACurrentReadStillClearsAnOutdatedVerdict(t *testing.T) {
	e := newProxyEnv(t)
	p := e.proxy()
	e.setRoutesCheck(p, &synapsev1alpha1.RoutesCheckStatus{Hash: "h", Result: synapsev1alpha1.ConfigCheckPassed})
	e.reloaded(p)

	if err := e.routes.recordRoutesCheck(e.ctx, p, &routesGate{Record: true}); err != nil {
		t.Fatal(err)
	}
	e.reloaded(p)
	if p.Status.RoutesCheck != nil {
		t.Fatalf("the outdated verdict was kept: %+v", p.Status.RoutesCheck)
	}
}

// A Conflict is not an error: the next reconcile reads the fresh proxy.
func TestRouteReconcile_ARoutesCheckConflictRequeuesWithoutAnError(t *testing.T) {
	e := newProxyEnv(t)
	p := e.proxy()
	e.setRoutesCheck(p, &synapsev1alpha1.RoutesCheckStatus{Hash: "h", Result: synapsev1alpha1.ConfigCheckPassed})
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
	if err != nil {
		t.Fatalf("a Conflict must not be returned as an error: %v", err)
	}
	if !res.Requeue {
		t.Fatalf("want an immediate requeue, got %+v", res)
	}
}
