package provider

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/cloud-provider/api"
	servicehelper "k8s.io/cloud-provider/service/helpers"
	"k8s.io/klog/v2"
)

const (
	// LoadBalancerClass is the spec.loadBalancerClass value that asks this controller to provide
	// the Service's load balancer. It names the backend rather than the controller, so a second
	// backend would be a second class (boostrun.com/<backend>) and a Service can say which one it
	// wants. The class and the network cluster's fabric have to agree.
	LoadBalancerClass = "boostrun.com/netris"

	// ClassControllerName is the name the class controller is registered under, so it can be
	// selected with --controllers.
	ClassControllerName = "boostrun-class-service-controller"

	// classFinalizer keeps a Service around until this controller has deleted its load balancers.
	// It is deliberately not the upstream controller's service.kubernetes.io/load-balancer-cleanup:
	// the upstream controller treats that finalizer, on any Service being deleted, as a reason to
	// run its own delete path, and it does not look at loadBalancerClass when it does. A separate
	// finalizer keeps the two controllers on disjoint sets of Services.
	classFinalizer = "boostrun.com/load-balancer-cleanup"

	// toBeDeletedTaint is the taint the cluster autoscaler sets on a node it is draining. It
	// matches the upstream service controller's ToBeDeletedTaint.
	toBeDeletedTaint = "ToBeDeletedByClusterAutoscaler"

	// minRetryDelay and maxRetryDelay bound the backoff for a failed sync, as upstream's do.
	minRetryDelay = 5 * time.Second
	maxRetryDelay = 300 * time.Second
)

// ClassController serves Services that opt in with spec.loadBalancerClass: boostrun.com/netris.
//
// The upstream service controller only acts on Services whose loadBalancerClass is unset, so on
// a cluster that also runs another load balancer controller (Cilium's LB IPAM, MetalLB, ...)
// every unclassed Service is claimed by both and they overwrite each other's status. A class
// makes ownership explicit: unclassed Services stay with the upstream controller, Services with
// this class are served here, and Services with any other class are left alone.
type ClassController struct {
	lb          *loadBalancers
	kubeClient  kubernetes.Interface
	services    coreinformers.ServiceInformer
	nodes       coreinformers.NodeInformer
	clusterName string
	queue       workqueue.TypedRateLimitingInterface[string]
}

// Name returns the controller's name, as used by --controllers.
func (c *ClassController) Name() string { return ClassControllerName }

func newClassController(lb *loadBalancers, kubeClient kubernetes.Interface, services coreinformers.ServiceInformer, nodes coreinformers.NodeInformer, clusterName string) (*ClassController, error) {
	c := &ClassController{
		lb:          lb,
		kubeClient:  kubeClient,
		services:    services,
		nodes:       nodes,
		clusterName: clusterName,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](minRetryDelay, maxRetryDelay),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: ClassControllerName},
		),
	}
	if _, err := services.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueue,
		UpdateFunc: c.onServiceUpdate,
		DeleteFunc: c.enqueue,
	}); err != nil {
		return nil, fmt.Errorf("registering the Service event handler: %w", err)
	}
	if _, err := nodes.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(interface{}) { c.enqueueAll() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldNode, ok := oldObj.(*v1.Node)
			if !ok {
				return
			}
			newNode, ok := newObj.(*v1.Node)
			if !ok || !nodeChanged(oldNode, newNode) {
				return
			}
			c.enqueueAll()
		},
		DeleteFunc: func(interface{}) { c.enqueueAll() },
	}); err != nil {
		return nil, fmt.Errorf("registering the Node event handler: %w", err)
	}
	return c, nil
}

// onServiceUpdate queues a Service whose spec or annotations changed, or that started being
// deleted. Status is written by this controller, so a status-only change must not requeue: that
// would be a loop between the patch and the watch event. A status change that comes from another
// controller is what the reporter watches for, which is why this controller can ignore it.
func (c *ClassController) onServiceUpdate(oldObj, newObj interface{}) {
	oldService, ok := oldObj.(*v1.Service)
	if !ok {
		return
	}
	newService, ok := newObj.(*v1.Service)
	if !ok {
		return
	}
	if !reflect.DeepEqual(oldService.Spec, newService.Spec) ||
		!reflect.DeepEqual(oldService.Annotations, newService.Annotations) ||
		(oldService.DeletionTimestamp == nil) != (newService.DeletionTimestamp == nil) {
		// Either side may be the one this controller owns: losing the class (a type change)
		// still needs a release.
		if classed(newService) || hasClassFinalizer(newService) || classed(oldService) || hasClassFinalizer(oldService) {
			c.enqueue(newService)
		}
	}
}

// Run processes Services until ctx is cancelled. It is started by the controller manager, after
// leader election, so only the leader reconciles.
func (c *ClassController) Run(ctx context.Context, workers int) {
	defer utilruntime.HandleCrash()
	defer c.queue.ShutDown()
	klog.Infof("starting %s", ClassControllerName)
	defer klog.Infof("shutting down %s", ClassControllerName)
	if !cache.WaitForCacheSync(ctx.Done(), c.services.Informer().HasSynced, c.nodes.Informer().HasSynced) {
		klog.Errorf("%s: caches did not sync", ClassControllerName)
		return
	}
	for i := 0; i < workers; i++ {
		go wait.UntilWithContext(ctx, c.runWorker, time.Second)
	}
	<-ctx.Done()
}

func (c *ClassController) runWorker(ctx context.Context) {
	for c.processNextItem(ctx) {
	}
}

func (c *ClassController) processNextItem(ctx context.Context) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)

	err := c.syncService(ctx, key)
	if err == nil {
		c.queue.Forget(key)
		return true
	}
	// A RetryError carries the delay the platform asked for, and a load balancer that is still
	// provisioning is not a failure: retry then, without backing off or warning about it.
	var retry *api.RetryError
	if errors.As(err, &retry) {
		klog.V(2).Infof("service %s: %v; retrying in %s", key, err, retry.RetryAfter())
		c.queue.AddAfter(key, retry.RetryAfter())
		return true
	}
	utilruntime.HandleError(fmt.Errorf("syncing Service %s: %w", key, err))
	c.queue.AddRateLimited(key)
	return true
}

func (c *ClassController) syncService(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		// Not a key this controller produced.
		return nil
	}
	service, err := c.services.Lister().Services(namespace).Get(name)
	if apierrors.IsNotFound(err) {
		// Gone. Either this controller removed the finalizer and the API server finished the
		// delete, or an operator removed it by hand (the README says how, for the case where the
		// controller is uninstalled first). There is nothing left to reconcile either way.
		klog.V(2).Infof("service %s: gone, nothing to reconcile", key)
		return nil
	}
	if err != nil {
		return err
	}
	// The informer's copy is shared; the provider takes a *v1.Service and nothing here may
	// scribble on the cache.
	service = service.DeepCopy()

	switch {
	case !classed(service):
		// The API server clears the class when the type changes away from LoadBalancer, so this
		// is the only way a Service loses it. The upstream controller looks for its own
		// finalizer, which a classed Service never carries, so releasing here is the only way
		// the load balancers go.
		if hasClassFinalizer(service) {
			return c.release(ctx, service)
		}
		return nil
	case service.DeletionTimestamp != nil:
		return c.release(ctx, service)
	case !c.lb.managed(service):
		// Opted out with the annotation. For an unclassed Service another controller picks it up;
		// for a classed one nothing does, because no other controller serves this class, so say so
		// rather than leaving the Service pending with no explanation.
		// Only while there is a finalizer to drop: an opted-out Service that is already released
		// stays classed, so it is re-synced on every node change, and each of those syncs would
		// otherwise cost a platform call that can only ever answer "nothing pending".
		if hasClassFinalizer(service) {
			pending, err := c.lb.LoadBalancersPending(ctx, service)
			if err != nil {
				return err
			}
			if pending {
				c.lb.event(service, v1.EventTypeNormal, reasonOptedOut, fmt.Sprintf(
					"%s is \"false\", so the BoostRun load balancer is being deleted; no controller serves "+
						"loadBalancerClass %s, so this Service has no external address until the annotation is "+
						"removed or the class is changed", AnnotationEnabled, LoadBalancerClass))
			}
		}
		return c.release(ctx, service)
	}

	if !hasClassFinalizer(service) {
		if err := c.addFinalizer(service); err != nil {
			return err
		}
	}
	c.lb.event(service, v1.EventTypeNormal, "EnsuringLoadBalancer", "Ensuring load balancer")
	nodes, err := c.stableNodes()
	if err != nil {
		return err
	}
	status, err := c.lb.EnsureLoadBalancer(ctx, c.clusterName, service, nodes)
	if err != nil {
		var retry *api.RetryError
		if !errors.As(err, &retry) {
			c.lb.event(service, v1.EventTypeWarning, "SyncLoadBalancerFailed", "Error syncing load balancer: "+err.Error())
		}
		return err
	}
	if err := c.patchStatus(service, status); err != nil {
		return err
	}
	c.lb.event(service, v1.EventTypeNormal, "EnsuredLoadBalancer", "Ensured load balancer")
	return nil
}

// release deletes the platform load balancers of a Service this controller no longer serves,
// clears the address it published, and removes the cleanup finalizer. It is safe to call when
// nothing was created.
func (c *ClassController) release(ctx context.Context, service *v1.Service) error {
	if !hasClassFinalizer(service) {
		return nil
	}
	// A live, unclassed Service belongs to the upstream controller again, which finds the load
	// balancers by name and adopts them. Deleting them here would take the Service down and the
	// upstream controller would not put them back: it does not watch status, so nothing would
	// re-sync it until some unrelated change. Hand the Service over instead.
	if service.DeletionTimestamp == nil && service.Spec.Type == v1.ServiceTypeLoadBalancer &&
		service.Spec.LoadBalancerClass == nil {
		klog.V(2).Infof("service %s/%s: class removed, handing it back to the upstream controller",
			service.Namespace, service.Name)
		c.lb.event(service, v1.EventTypeNormal, "LoadBalancerHandedOver",
			"loadBalancerClass was removed, so the load balancers are left in place for the upstream "+
				"controller, which adopts them by name")
		return c.removeFinalizer(service)
	}
	// This waits for the platform to finish deleting and returns a retry until it has, so the
	// finalizer below is only reached once the load balancers are really gone.
	if err := c.lb.EnsureLoadBalancerDeleted(ctx, c.clusterName, service); err != nil {
		var retry *api.RetryError
		if !errors.As(err, &retry) {
			c.lb.event(service, v1.EventTypeWarning, "SyncLoadBalancerFailed", "Error syncing load balancer: "+err.Error())
		}
		return err
	}
	if service.DeletionTimestamp == nil {
		// The address is gone, so stop advertising it. Nothing else would: this controller does
		// not watch status, and the Service is no longer reconciled once the finalizer is off.
		if err := c.patchStatus(service, &v1.LoadBalancerStatus{}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	if err := c.removeFinalizer(service); err != nil {
		return err
	}
	c.lb.event(service, v1.EventTypeNormal, "DeletedLoadBalancer", "Deleted load balancer")
	return nil
}

func classed(service *v1.Service) bool {
	return service.Spec.LoadBalancerClass != nil && *service.Spec.LoadBalancerClass == LoadBalancerClass
}

func hasClassFinalizer(service *v1.Service) bool {
	for _, finalizer := range service.Finalizers {
		if finalizer == classFinalizer {
			return true
		}
	}
	return false
}

func (c *ClassController) enqueue(obj interface{}) {
	// Filter here, not in enqueueAll, so a Service this controller does not own never reaches the
	// queue: the informer hands us every Service in the cluster.
	if service, ok := obj.(*v1.Service); ok && !classed(service) && !hasClassFinalizer(service) {
		return
	}
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("getting the key of a Service: %w", err))
		return
	}
	c.queue.Add(key)
}

// enqueueAll queues every Service this controller owns, for a change that affects all of them.
func (c *ClassController) enqueueAll() {
	services, err := c.services.Lister().List(labels.Everything())
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("listing Services: %w", err))
		return
	}
	for _, service := range services {
		if classed(service) || hasClassFinalizer(service) {
			c.enqueue(service)
		}
	}
}

func (c *ClassController) addFinalizer(service *v1.Service) error {
	updated := service.DeepCopy()
	updated.Finalizers = append(updated.Finalizers, classFinalizer)
	_, err := servicehelper.PatchService(c.kubeClient.CoreV1(), service, updated)
	return err
}

func (c *ClassController) removeFinalizer(service *v1.Service) error {
	updated := service.DeepCopy()
	finalizers := make([]string, 0, len(updated.Finalizers))
	for _, finalizer := range updated.Finalizers {
		if finalizer != classFinalizer {
			finalizers = append(finalizers, finalizer)
		}
	}
	updated.Finalizers = finalizers
	_, err := servicehelper.PatchService(c.kubeClient.CoreV1(), service, updated)
	return err
}

func (c *ClassController) patchStatus(service *v1.Service, status *v1.LoadBalancerStatus) error {
	if servicehelper.LoadBalancerStatusEqual(&service.Status.LoadBalancer, status) {
		return nil
	}
	updated := service.DeepCopy()
	updated.Status.LoadBalancer = *status
	_, err := servicehelper.PatchService(c.kubeClient.CoreV1(), service, updated)
	return err
}

// stableNodes returns the nodes a load balancer may send traffic to, mirroring the upstream
// service controller's stableNodeSetPredicates: not deleted, not excluded from external load
// balancers, and not draining. Readiness is deliberately not part of the set, as upstream
// documents: a control-plane hiccup that marks every node NotReady for a few seconds must not
// empty a serving load balancer, and a node that is briefly NotReady keeps draining its
// connections instead of being cut off.
func (c *ClassController) stableNodes() ([]*v1.Node, error) {
	all, err := c.nodes.Lister().List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("listing nodes: %w", err)
	}
	stable := make([]*v1.Node, 0, len(all))
	for _, node := range all {
		if node.DeletionTimestamp != nil || excludedFromLoadBalancers(node) || toBeDeleted(node) {
			continue
		}
		stable = append(stable, node)
	}
	return stable, nil
}

// nodeChanged reports whether a Node changed in a way that affects the backends of a load
// balancer, mirroring the upstream controller's shouldSyncUpdatedNode: the exclusion label and
// the provider ID. Heartbeats, readiness flaps and a draining taint do not re-sync every Service,
// so adding the taint does not cut a node out from under open connections.
func nodeChanged(oldNode, newNode *v1.Node) bool {
	return excludedFromLoadBalancers(oldNode) != excludedFromLoadBalancers(newNode) ||
		oldNode.Spec.ProviderID != newNode.Spec.ProviderID ||
		(oldNode.DeletionTimestamp == nil) != (newNode.DeletionTimestamp == nil) ||
		!reflect.DeepEqual(oldNode.Status.Addresses, newNode.Status.Addresses)
}

// excludedFromLoadBalancers mirrors the upstream service controller's nodeIncludedPredicate: a
// node carrying the label with a true value keeps its traffic out of load balancers, and an
// unparseable value is treated as excluded.
func excludedFromLoadBalancers(node *v1.Node) bool {
	value, ok := node.Labels[v1.LabelNodeExcludeBalancers]
	if !ok {
		return false
	}
	excluded, err := strconv.ParseBool(value)
	if err != nil {
		return true
	}
	return excluded
}

func toBeDeleted(node *v1.Node) bool {
	for _, taint := range node.Spec.Taints {
		if taint.Key == toBeDeletedTaint {
			return true
		}
	}
	return false
}
