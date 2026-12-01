package provider

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/cloud-provider/api"
	"k8s.io/klog/v2"
)

// ReporterControllerName is the name the reporter is registered under, so it can be selected with
// --controllers.
const ReporterControllerName = "boostrun-foreign-ip-reporter"

// Reporter reports a Service whose published address belongs to another load balancer controller.
//
// It exists because the controller that owns a Service is the only one that would notice, and for
// an unclassed Service that controller is the upstream one, which never looks at status: it
// compares spec and the node set, so another controller overwriting status does not schedule a
// sync. The result is a Service that advertises an address this controller's load balancer does
// not hold, with the load balancer healthy throughout and nothing to reveal the mismatch.
//
// This controller watches status on every LoadBalancer Service and writes nothing but events. It
// cannot interfere with the other two: a Service it reports is still provisioned, updated and
// deleted by whichever controller owns it.
type Reporter struct {
	lb       *loadBalancers
	services coreinformers.ServiceInformer
	queue    workqueue.TypedRateLimitingInterface[string]
}

// Name returns the controller's name, as used by --controllers.
func (r *Reporter) Name() string { return ReporterControllerName }

func newReporter(lb *loadBalancers, services coreinformers.ServiceInformer) (*Reporter, error) {
	r := &Reporter{
		lb:       lb,
		services: services,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](minRetryDelay, maxRetryDelay),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: ReporterControllerName},
		),
	}
	if _, err := services.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    r.enqueue,
		UpdateFunc: r.onServiceUpdate,
	}); err != nil {
		return nil, fmt.Errorf("registering the Service event handler: %w", err)
	}
	return r, nil
}

// onServiceUpdate queues a Service whose published address changed. That is the only thing this
// controller cares about: a status write that leaves the address alone, which is most of them, is
// not a disagreement with anyone.
func (r *Reporter) onServiceUpdate(oldObj, newObj interface{}) {
	oldService, ok := oldObj.(*v1.Service)
	if !ok {
		return
	}
	newService, ok := newObj.(*v1.Service)
	if !ok {
		return
	}
	if reflect.DeepEqual(oldService.Status.LoadBalancer, newService.Status.LoadBalancer) {
		return
	}
	r.enqueue(newService)
}

// Run processes Services until ctx is cancelled. It is started by the controller manager, after
// leader election, so only the leader reports.
func (r *Reporter) Run(ctx context.Context, workers int) {
	defer utilruntime.HandleCrash()
	defer r.queue.ShutDown()
	klog.Infof("starting %s", ReporterControllerName)
	defer klog.Infof("shutting down %s", ReporterControllerName)
	if !cache.WaitForCacheSync(ctx.Done(), r.services.Informer().HasSynced) {
		klog.Errorf("%s: caches did not sync", ReporterControllerName)
		return
	}
	for i := 0; i < workers; i++ {
		go wait.UntilWithContext(ctx, r.runWorker, time.Second)
	}
	<-ctx.Done()
}

func (r *Reporter) runWorker(ctx context.Context) {
	for r.processNextItem(ctx) {
		// processNextItem returns false once the queue is shut down.
	}
}

func (r *Reporter) processNextItem(ctx context.Context) bool {
	key, shutdown := r.queue.Get()
	if shutdown {
		return false
	}
	defer r.queue.Done(key)

	err := r.checkService(ctx, key)
	if err == nil {
		r.queue.Forget(key)
		return true
	}
	// A throttle carries the delay the platform asked for and is not a failure.
	var retry *api.RetryError
	if errors.As(err, &retry) {
		klog.V(2).Infof("service %s: %v; retrying in %s", key, err, retry.RetryAfter())
		r.queue.AddAfter(key, retry.RetryAfter())
		return true
	}
	utilruntime.HandleError(fmt.Errorf("checking Service %s: %w", key, err))
	r.queue.AddRateLimited(key)
	return true
}

func (r *Reporter) checkService(ctx context.Context, key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		// Not a key this controller produced.
		return nil
	}
	service, err := r.services.Lister().Services(namespace).Get(name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	// Only a Service that is meant to have an external address, and has one, can disagree about
	// which one. Re-checked here because the Service may have changed since it was queued.
	if !reportsForeignIP(service) {
		return nil
	}
	// The informer's copy is shared; the provider takes a *v1.Service.
	return r.lb.CheckForeignIP(ctx, service.DeepCopy())
}

// reportsForeignIP reports whether the Service is worth a platform call: it has to be a
// LoadBalancer that is not being deleted, and it has to be publishing an address. An address that
// is being cleared is not a disagreement with anyone, and most status writes are exactly that.
func reportsForeignIP(service *v1.Service) bool {
	return service.Spec.Type == v1.ServiceTypeLoadBalancer &&
		service.DeletionTimestamp == nil &&
		len(service.Status.LoadBalancer.Ingress) > 0
}

func (r *Reporter) enqueue(obj interface{}) {
	service, ok := obj.(*v1.Service)
	if !ok {
		return
	}
	// Filter here, not in the informer handler, so a Service that can never have an external
	// address never reaches the queue: the informer hands us every Service in the cluster.
	if !reportsForeignIP(service) {
		return
	}
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("getting the key of a Service: %w", err))
		return
	}
	r.queue.Add(key)
}
