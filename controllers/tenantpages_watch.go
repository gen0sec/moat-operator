package controllers

import (
	"context"
	"strings"

	networkingv1 "k8s.io/api/networking/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const (
	// ingressTenantPagesIndex and httpRouteTenantPagesIndex find the objects
	// whose response-pages-configmap annotation names a ConfigMap.
	ingressTenantPagesIndex   = "metadata.annotations.response-pages-configmap"
	httpRouteTenantPagesIndex = ingressTenantPagesIndex
)

// tenantPagesIndexer indexes an object by the ConfigMap its annotation names.
func tenantPagesIndexer(obj client.Object) []string {
	if name := strings.TrimSpace(obj.GetAnnotations()[annPrefix+"response-pages-configmap"]); name != "" {
		return []string{name}
	}
	return nil
}

// indexTenantPages makes the claims of Ingresses and HTTPRoutes findable by
// the ConfigMap they name.
func (r *SynapseRouteReconciler) indexTenantPages(mgr ctrl.Manager) error {
	ctx := context.Background()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &networkingv1.Ingress{}, ingressTenantPagesIndex, tenantPagesIndexer); err != nil {
		return err
	}
	if !r.GatewayAPI {
		return nil
	}
	return mgr.GetFieldIndexer().IndexField(ctx, &gwv1.HTTPRoute{}, httpRouteTenantPagesIndex, tenantPagesIndexer)
}

// tenantPageReaders maps a ConfigMap to the proxies that may use it as a
// tenant page set: those with allowTenantConfigMaps on, when an Ingress or
// HTTPRoute of the ConfigMap's namespace names it. The claim is looked up by
// index, so a ConfigMap nobody names costs one lookup and no render; that
// holds when the ConfigMap is created after its claimant too, which a ledger
// would miss, as it only has entries for ConfigMaps that exist and resolve.
// Which proxy an object binds to depends on classes and Gateways, so every
// proxy that allows tenant ConfigMaps is asked; a render that finds nothing
// new writes nothing.
func (r *SynapseRouteReconciler) tenantPageReaders(ctx context.Context, cm client.Object) []reconcile.Request {
	log := ctrl.LoggerFrom(ctx)
	opts := []client.ListOption{client.InNamespace(cm.GetNamespace()), client.MatchingFields{ingressTenantPagesIndex: cm.GetName()}}
	var ingresses networkingv1.IngressList
	if err := r.List(ctx, &ingresses, opts...); err != nil {
		log.Error(err, "list Ingresses naming a tenant ConfigMap")
		return nil
	}
	claimed := len(ingresses.Items) > 0
	if !claimed && r.GatewayAPI {
		var routes gwv1.HTTPRouteList
		if err := r.List(ctx, &routes, opts...); err != nil {
			log.Error(err, "list HTTPRoutes naming a tenant ConfigMap")
			return nil
		}
		claimed = len(routes.Items) > 0
	}
	if !claimed {
		return nil
	}
	var proxies synapsev1alpha1.SynapseProxyList
	if err := r.List(ctx, &proxies); err != nil {
		log.Error(err, "list SynapseProxies for a tenant ConfigMap")
		return nil
	}
	var reqs []reconcile.Request
	for i := range proxies.Items {
		if pages := proxies.Items[i].Spec.ResponsePages; pages != nil && pages.AllowTenantConfigMaps {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&proxies.Items[i])})
		}
	}
	return reqs
}
