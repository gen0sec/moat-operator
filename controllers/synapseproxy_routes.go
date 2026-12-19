package controllers

import (
	"context"
	"reflect"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"
	gwv1beta1 "sigs.k8s.io/gateway-api/apis/v1beta1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The two objects this controller writes for a SynapseProxy, and the proxy's
// pods mount.
func proxyUpstreamsName(proxy *synapsev1alpha1.SynapseProxy) types.NamespacedName {
	return types.NamespacedName{Namespace: proxy.Namespace, Name: proxy.Name + "-upstreams"}
}

// proxyResponsePagesName is the operator's own copy of the response pages
// the proxy has accepted. It is not mounted anywhere.
func proxyResponsePagesName(proxy *synapsev1alpha1.SynapseProxy) types.NamespacedName {
	return types.NamespacedName{Namespace: proxy.Namespace, Name: proxy.Name + "-response-pages"}
}

func proxyCertsName(proxy *synapsev1alpha1.SynapseProxy) types.NamespacedName {
	return types.NamespacedName{Namespace: proxy.Namespace, Name: proxy.Name + "-certs"}
}

// proxyHostClaimsName is the ledger of when each host claim was first seen.
func proxyHostClaimsName(proxy *synapsev1alpha1.SynapseProxy) types.NamespacedName {
	return types.NamespacedName{Namespace: proxy.Namespace, Name: proxy.Name + "-host-claims"}
}

// SynapseRouteReconciler renders, for each SynapseProxy, the routes and TLS
// certificates of the Ingresses that belong to it: a ConfigMap
// `<name>-upstreams` and a Secret `<name>-certs`, both controlled by the
// proxy.
//
// An Ingress belongs to a proxy through its IngressClass. The class must be
// ours (spec.controller) and name the proxy in spec.parameters. The proxy
// does not get a say: its certificates Secret receives the TLS private keys
// of every Ingress it serves, from whatever namespace, so who serves a class
// is decided on the cluster-scoped object.
//
// The rendering itself is IngressReconciler's, run once per proxy.
//
// What it needs to be allowed is in config/proxy-controller/rbac.yaml; see
// SynapseProxyReconciler.
type SynapseRouteReconciler struct {
	client.Client
	// ClusterDomain for backend FQDNs (default cluster.local).
	ClusterDomain string
	// Recorder emits Events on the Ingresses. May be nil.
	Recorder record.EventRecorder
	// GatewayAPI says the cluster has the Gateway API kinds, so that the
	// Gateways handed to a proxy are rendered too; see GatewayAPIServed.
	GatewayAPI bool
	// Namespace is the one the operator is limited to, or empty. What it
	// does not see outside it is not taken for gone.
	Namespace string
	// Reader reads the claim ledger without a cache, so that the age of a
	// claim is never read from before the last write. nil ⇒ Client.
	Reader client.Reader
	// Clock is where "now" comes from. nil ⇒ time.Now.
	Clock func() time.Time
	// Checker runs the checks of the routes of a proxy that sets
	// spec.configCheck.routes. nil ⇒ none is run.
	Checker Checker
	// NoJobs says the operator may not use Jobs, so they are not watched.
	NoJobs bool
}

func (r *SynapseRouteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var proxy synapsev1alpha1.SynapseProxy
	if err := r.Get(ctx, req.NamespacedName, &proxy); err != nil {
		if apierrors.IsNotFound(err) {
			forgetProxyGauges(req.Namespace, req.Name)
			return ctrl.Result{}, r.sweepGateways(ctx)
		}
		return ctrl.Result{}, err
	}
	if !proxy.DeletionTimestamp.IsZero() {
		// Both outputs go with the proxy; there is nothing left to render.
		// What it said about its Gateways is not owned by it, and stays
		// until it is taken back.
		return ctrl.Result{}, r.sweepGateways(ctx)
	}

	var classes networkingv1.IngressClassList
	if err := r.List(ctx, &classes); err != nil {
		return ctrl.Result{}, err
	}
	bound := boundIngressClasses(classes.Items, &proxy)

	addresses, err := r.proxyAddresses(ctx, &proxy)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A fresh value every time: IngressReconciler carries per-run state.
	render := &IngressReconciler{
		Client:                r.Client,
		IngressClassMatch:     func(name string) bool { return bound[name] },
		UpstreamsOutConfigMap: proxyUpstreamsName(&proxy),
		CertsOutSecret:        proxyCertsName(&proxy),
		OwnerRef:              metav1.NewControllerRef(&proxy, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy")),
		ClusterDomain:         r.ClusterDomain,
		StickySecretFile:      proxyStickyKeyFile,
		// The pods read the routes through a volume the kubelet refreshes
		// on its own schedule. A Service's cluster IP is still right a
		// minute later; a pod address may not be.
		ResolveBackendClusterIPs: true,
		StatusAddresses:          addresses,
		Recorder:                 r.Recorder,
		HostOwnership:            proxy.Spec.HostOwnership != "None",
		GatewayHSTSDelegation:    proxy.Spec.GatewayHSTSDelegation,
		HostClaims:               proxyHostClaimsName(&proxy),
		LedgerReader:             r.Reader,
		RecordClaims:             true,
		EventsOn:                 &proxy,
		Clock:                    r.Clock,
	}
	if u := proxy.Spec.UpstreamTLS; u != nil {
		render.DefaultUpstreamTLS = &DefaultUpstreamTLS{Verify: u.Verify}
		if ref := u.CASecretRef; ref != nil {
			render.DefaultUpstreamTLS.CASecret = types.NamespacedName{Namespace: proxy.Namespace, Name: ref.Name}
			render.DefaultUpstreamTLS.CAKey = ref.Key
		}
	}
	if h := proxy.Spec.HSTS; h != nil {
		render.DefaultHSTS = &DefaultHSTS{MaxAgeSeconds: h.MaxAgeSeconds, IncludeSubdomains: h.IncludeSubdomains, Preload: h.Preload}
	}
	if d := proxy.Spec.RouteDefaults; d != nil {
		render.DefaultForwardedFor, render.DefaultCircuitBreaker = d.ForwardedFor, d.CircuitBreaker
		if ph := d.PassiveHealth; ph != nil {
			render.DefaultPassiveHealth = &passiveHealth{maxConnectFailures: ph.MaxConnectFailures, ejectionSeconds: ph.EjectionSeconds}
		}
	}
	if proxy.Spec.ResponsePages != nil {
		if render.ResponsePages, err = r.acceptedResponsePages(ctx, &proxy); err != nil {
			return ctrl.Result{}, err
		}
	}
	var (
		gatewayIn     gatewayInputs
		gatewayStatus gatewayStatuses
		lookups       = func() error { return nil }
	)
	if r.GatewayAPI {
		if gatewayIn, lookups, err = r.gatewayInputs(ctx, &proxy); err != nil {
			return ctrl.Result{}, err
		}
		render.ExtraClaims = gatewayIn.claims
		render.RenderExtra = func(ctx context.Context, m *renderModel) error {
			gatewayStatus = translateGateways(gatewayIn, m)
			for i := range gatewayIn.routes {
				rt := &gatewayIn.routes[i]
				if refused := gatewayStatus.routeSwitchRefused[client.ObjectKeyFromObject(rt)]; len(refused) > 0 {
					render.reportRouteSwitches(ctx, rt, annSettings{routeSwitchRefused: refused})
				}
				if refused := gatewayStatus.annotationRefused[client.ObjectKeyFromObject(rt)]; len(refused) > 0 {
					render.reportUnsupportedAnnotations(ctx, rt, refused)
				}
				render.reportGatewayEvents(ctx, rt, gatewayStatus.annotationEvents[client.ObjectKeyFromObject(rt)])
			}
			render.settleProgrammed(ctx, m, gatewayIn.routes, gatewayStatus)
			// Rendered from a lookup that failed, the routes would lack a
			// backend that is there: nothing is written, and it is retried.
			return lookups()
		}
	}
	var gate *routesGate
	if cc := proxy.Spec.ConfigCheck; cc != nil && cc.Routes && r.Checker != nil && checkPolicy(cc) != synapsev1alpha1.ConfigCheckOff {
		gate = &routesGate{client: r.Client, checker: r.Checker, recorder: r.Recorder, proxy: &proxy, policy: checkPolicy(cc)}
		render.RoutesGate = gate.Check
	}
	var tenants *tenantStep
	if pages := proxy.Spec.ResponsePages; pages != nil && pages.AllowTenantConfigMaps && gate != nil {
		var reader client.Reader = r.Client
		if r.Reader != nil {
			reader = r.Reader
		}
		tenants = &tenantStep{client: r.Client, reader: reader, checker: r.Checker, recorder: r.Recorder, proxy: &proxy}
		render.TenantPages = tenants.Run
	} else if err := r.dropTenantPages(ctx, &proxy); err != nil {
		return ctrl.Result{}, err
	}
	var claimsNotRecorded bool
	if _, _, _, err = render.renderCounting(ctx, new(int), &claimsNotRecorded); err != nil {
		// It is retried, but until it succeeds the proxy serves the routes
		// and certificates of the last render that did, and says nothing.
		mProxyRenderErrors.WithLabelValues(proxy.Namespace, proxy.Name).Inc()
		if r.Recorder != nil {
			r.Recorder.Eventf(&proxy, corev1.EventTypeWarning, "RoutesNotRendered", "%v", err)
		}
		return ctrl.Result{}, err
	}
	if err := r.recordRoutesCheck(ctx, &proxy, gate); apierrors.IsConflict(err) {
		// The proxy was read from before a newer verdict. The next
		// reconcile reads the fresh one.
		return ctrl.Result{Requeue: true}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	r.warnRefusedObjects(&proxy, gate)
	if r.GatewayAPI {
		// After the routes are written: a status that says programmed is
		// about what the proxy has been given. While they are held, only
		// what has no status yet gets one, and it says nothing is programmed.
		if gate != nil && gate.Held {
			gatewayStatus = heldGatewayStatuses(gatewayIn, gatewayStatus)
		}
		if err := r.writeGatewayStatuses(ctx, gatewayIn, gatewayStatus); err != nil {
			return ctrl.Result{}, err
		}
	}
	if claimsNotRecorded {
		// The routes are right for now. Without the ledger written, a
		// claim is aged afresh by the next render, so this is retried.
		if r.Recorder != nil {
			r.Recorder.Eventf(&proxy, corev1.EventTypeWarning, "HostClaimLedgerNotWritten",
				"the host claim ledger %s could not be written; hosts are still given to the namespace that held them, and new claims are aged afresh until the write succeeds", proxyHostClaimsName(&proxy).Name)
		}
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	var wait time.Duration
	if gate != nil {
		wait = gate.Requeue
	}
	if tenants != nil && tenants.Requeue > 0 && (wait == 0 || tenants.Requeue < wait) {
		wait = tenants.Requeue
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

// dropTenantPages removes what tenant ConfigMaps left behind once they are
// switched off: the ledger and the check Jobs.
func (r *SynapseRouteReconciler) dropTenantPages(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) error {
	if err := deleteTenantLedger(ctx, r.Client, proxy); err != nil {
		return err
	}
	if r.NoJobs {
		return nil
	}
	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, client.InNamespace(proxy.Namespace), client.MatchingLabels{proxyPartLabel: proxyPartTenantPagesCheck, checkForLabel: proxy.Name}); err != nil {
		return err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if !metav1.IsControlledBy(j, proxy) {
			continue
		}
		if err := r.Delete(ctx, j, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// recordRoutesCheck writes the verdict on the routes to status.routesCheck,
// the only part of the status this controller writes. The proxy controller
// turns it into a condition. A verdict stays while the routes it is about
// are held, and goes when they are not. The patch carries the resourceVersion
// proxy was read at, so a stale read cannot overwrite a newer verdict: it
// fails with a Conflict.
func (r *SynapseRouteReconciler) recordRoutesCheck(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, gate *routesGate) error {
	want := proxy.Status.RoutesCheck
	switch {
	case gate == nil:
		want = nil
	case gate.Record:
		want = gate.Status
	}
	if reflect.DeepEqual(want, proxy.Status.RoutesCheck) {
		return nil
	}
	before := proxy.DeepCopy()
	proxy.Status.RoutesCheck = want
	return r.Status().Patch(ctx, proxy, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// warnRefusedObjects tells each object whose change Synapse refused. It says
// which of the object's hosts, and where the reason is: the check's own text
// can name other tenants, so it stays on the proxy.
func (r *SynapseRouteReconciler) warnRefusedObjects(proxy *synapsev1alpha1.SynapseProxy, gate *routesGate) {
	if r.Recorder == nil || gate == nil {
		return
	}
	for _, b := range gate.Blamed {
		r.Recorder.Eventf(b.obj, corev1.EventTypeWarning, ReasonRoutesChangeRefused,
			"Synapse refused a change to the routes of %s, and they are not live. See the %s condition of SynapseProxy %s/%s",
			strings.Join(b.hosts, ", "), ConditionRoutesValid, proxy.Namespace, proxy.Name)
	}
}

// sweepGateways is sweepGatewayStatuses where the Gateway API is served.
func (r *SynapseRouteReconciler) sweepGateways(ctx context.Context) error {
	if !r.GatewayAPI {
		return nil
	}
	return r.sweepGatewayStatuses(ctx)
}

// boundIngressClasses returns the names of the IngressClasses that hand
// their Ingresses to proxy.
func boundIngressClasses(classes []networkingv1.IngressClass, proxy *synapsev1alpha1.SynapseProxy) map[string]bool {
	bound := map[string]bool{}
	for i := range classes {
		ic := &classes[i]
		p := ic.Spec.Parameters
		if ic.Spec.Controller != ControllerName || p == nil {
			continue
		}
		if p.APIGroup == nil || *p.APIGroup != synapsev1alpha1.GroupVersion.Group || p.Kind != "SynapseProxy" {
			continue
		}
		// A SynapseProxy is namespaced, so the reference has to say which
		// namespace. A cluster-scoped reference names no proxy at all.
		if p.Scope == nil || *p.Scope != networkingv1.IngressClassParametersReferenceScopeNamespace {
			continue
		}
		if p.Namespace == nil || *p.Namespace != proxy.Namespace || p.Name != proxy.Name {
			continue
		}
		bound[ic.Name] = true
	}
	return bound
}

// proxyAddresses returns where the proxy is reachable from outside: the
// load-balancer addresses of the Service the proxy controls, if any.
func (r *SynapseRouteReconciler) proxyAddresses(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) ([]string, error) {
	var svc corev1.Service
	if err := r.Get(ctx, client.ObjectKeyFromObject(proxy), &svc); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&svc, proxy) {
		return nil, nil
	}
	var out []string
	for _, in := range svc.Status.LoadBalancer.Ingress {
		switch {
		case in.IP != "":
			out = append(out, in.IP)
		case in.Hostname != "":
			out = append(out, in.Hostname)
		}
	}
	return out, nil
}

// acceptedResponsePages reads the copy of the pages that passed the check.
// The user's ConfigMap is never read here. A copy that the proxy does not
// control, or that does not hold together, is not served.
func (r *SynapseRouteReconciler) acceptedResponsePages(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) (*responsePageSet, error) {
	var cm corev1.ConfigMap
	if err := r.Get(ctx, proxyResponsePagesName(proxy), &cm); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	ignore := func(why string) (*responsePageSet, error) {
		if r.Recorder != nil {
			r.Recorder.Eventf(proxy, corev1.EventTypeWarning, "ResponsePagesIgnored", "ConfigMap %s %s: no response pages are served from it", cm.Name, why)
		}
		return nil, nil
	}
	if !metav1.IsControlledBy(&cm, proxy) {
		return ignore("is not controlled by the proxy")
	}
	set, err := parseAcceptedResponsePages(&cm)
	if err != nil {
		return ignore(err.Error())
	}
	return set, nil
}

// forgetProxyGauges drops the per-proxy series of a proxy that is gone.
func forgetProxyGauges(namespace, name string) {
	mProxyHosts.DeleteLabelValues(namespace, name)
	mProxyRoutes.DeleteLabelValues(namespace, name)
	mProxyCerts.DeleteLabelValues(namespace, name)
	mProxyRenderErrors.DeleteLabelValues(namespace, name)
}

// SetupWithManager registers the controller. A render is a function of
// cluster-wide state, so a change to any of its inputs re-renders every
// proxy; an unchanged render writes nothing.
func (r *SynapseRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	everyProxy := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		var proxies synapsev1alpha1.SynapseProxyList
		if err := r.List(ctx, &proxies); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list SynapseProxies")
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(proxies.Items))
		for i := range proxies.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&proxies.Items[i])})
		}
		return reqs
	})
	// A Secret that holds a CA under another key is watched when a proxy's
	// spec.upstreamTLS.caSecretRef names it.
	tlsSecrets := secretWatch(func(ns, name string) bool {
		var proxies synapsev1alpha1.SynapseProxyList
		if err := r.List(context.Background(), &proxies, client.InNamespace(ns)); err != nil {
			return false
		}
		for i := range proxies.Items {
			if u := proxies.Items[i].Spec.UpstreamTLS; u != nil && u.CASecretRef != nil && u.CASecretRef.Name == name {
				return true
			}
		}
		return false
	})

	if err := r.indexTenantPages(mgr); err != nil {
		return err
	}
	b := ctrl.NewControllerManagedBy(mgr).
		// Named explicitly: the proxy's own controller is also `For` this kind.
		Named("synapse-proxy-routes").
		For(&synapsev1alpha1.SynapseProxy{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// The outputs: put back what someone edited or deleted.
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Secret{}).
		// A tenant edits its page set where the proxy does not own it. Only
		// the metadata is watched: the set is read when it is rendered. A
		// resync repeats an object unchanged, so only a new resourceVersion
		// counts. A tenant can drive these reconciles by editing its
		// ConfigMap, but no more than it can by editing its Ingress, which
		// everyProxy watches; an unchanged render writes nothing.
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.tenantPageReaders), builder.OnlyMetadata,
			builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})).
		Watches(&networkingv1.Ingress{}, everyProxy).
		Watches(&networkingv1.IngressClass{}, everyProxy).
		// Backend addresses, and the address of the proxy's own Service.
		Watches(&corev1.Service{}, everyProxy).
		// Certificate issuance and renewal, and a CA changing.
		Watches(&corev1.Secret{}, everyProxy, builder.WithPredicates(tlsSecrets))
	if !r.NoJobs {
		// A check that ends is news: the routes it held may now be written.
		b = b.Owns(&batchv1.Job{})
	}
	if r.GatewayAPI {
		// What is written to them is their status, which is not a reason
		// to look at them again.
		spec := builder.WithPredicates(predicate.GenerationChangedPredicate{})
		b = b.Watches(&gwv1.GatewayClass{}, everyProxy, spec).
			Watches(&gwv1.Gateway{}, everyProxy, spec).
			Watches(&gwv1.HTTPRoute{}, everyProxy, spec).
			Watches(&gwv1beta1.ReferenceGrant{}, everyProxy).
			// A listener may choose by their labels which namespaces attach.
			Watches(&corev1.Namespace{}, everyProxy, builder.WithPredicates(predicate.LabelChangedPredicate{}))
	}
	return b.Complete(r)
}
