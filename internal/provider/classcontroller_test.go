package provider

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	servicehelper "k8s.io/cloud-provider/service/helpers"

	"github.com/boostrun/boostrun-cloud-controller-manager/internal/brapi"
)

// drainQueue empties the work queue of the events the informers delivered while it was starting.
func drainQueue(controller *ClassController) {
	for controller.queue.Len() > 0 {
		key, shutdown := controller.queue.Get()
		if shutdown {
			return
		}
		controller.queue.Done(key)
	}
}

func TestForeignIngressIsReported(t *testing.T) {
	f := newFake()
	l, recorder := newEventLB(f, "nc-1")
	svc := service(tcp(80, 30080))
	nodes := []*v1.Node{node("10.0.0.1")}

	if _, err := l.EnsureLoadBalancer(context.Background(), "c", svc, nodes); !isRetry(err) {
		t.Fatalf("first ensure = %v, want a retry while pending", err)
	}
	f.activate()
	if _, err := l.EnsureLoadBalancer(context.Background(), "c", svc, nodes); err != nil {
		t.Fatal(err)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("no warning expected while the published address is ours: %v", got)
	}

	// Another controller publishes its own address over ours. The platform load balancer is
	// healthy, so this is the only sign that traffic to the published address goes elsewhere.
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	if _, err := l.EnsureLoadBalancer(context.Background(), "c", svc, nodes); err != nil {
		t.Fatal(err)
	}
	got := events(recorder)
	if len(got) != 1 {
		t.Fatalf("events = %v, want one warning", got)
	}
	for _, want := range []string{reasonForeignIP, "192.0.2.10", "203.0.113.10", AnnotationEnabled} {
		if !strings.Contains(got[0], want) {
			t.Fatalf("event %q does not mention %q", got[0], want)
		}
	}
}

func TestForeignIngressIsNotReportedBeforeOursIsKnown(t *testing.T) {
	f := newFake()
	l, recorder := newEventLB(f, "nc-1")
	svc := service(tcp(80, 30080))
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}

	if _, err := l.EnsureLoadBalancer(context.Background(), "c", svc, []*v1.Node{node("10.0.0.1")}); !isRetry(err) {
		t.Fatalf("err = %v", err)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("nothing to compare against yet, got %v", got)
	}
}

func TestClassControllerServesAClassedService(t *testing.T) {
	f := newFake()
	lb, recorder := newEventLB(f, "nc-1")
	controller, client := newTestClassControllerWith(t, lb, classedService(LoadBalancerClass, tcp(80, 30080)))

	// The first sync creates the platform load balancer and adds the cleanup finalizer. A load
	// balancer that is still provisioning is a retry, not a failure, so it warns about nothing.
	if err := controller.syncService(context.Background(), "prod/web"); !isRetry(err) {
		t.Fatalf("first sync = %v, want a retry while the load balancer is pending", err)
	}
	if got := events(recorder); len(got) != 0 {
		for _, event := range got {
			if strings.HasPrefix(event, "Warning") {
				t.Fatalf("a retry is not a failure, got %v", got)
			}
		}
	}
	if got := liveService(t, client).Finalizers; len(got) != 1 || got[0] != classFinalizer {
		t.Fatalf("finalizers = %v", got)
	}

	f.activate()
	eventually(t, "the finalizer to reach the cache", func() bool {
		cached, err := controller.services.Lister().Services("prod").Get("web")
		return err == nil && hasClassFinalizer(cached)
	})
	if err := controller.syncService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	ingress := liveService(t, client).Status.LoadBalancer.Ingress
	if len(ingress) != 1 || ingress[0].IP != "203.0.113.10" {
		t.Fatalf("ingress = %v", ingress)
	}
	if got := liveService(t, client).Finalizers; len(got) != 1 {
		t.Fatalf("the finalizer was added twice: %v", got)
	}
}

func TestClassControllerLeavesOtherServicesAlone(t *testing.T) {
	other := classedService("example.com/other", tcp(80, 30080))
	other.Name = "other"
	other.UID = "99999999-2222-3333-4444-555555555555"
	f := newFake()
	controller, client := newTestClassController(t, f, service(tcp(80, 30080)), other)

	for _, key := range []string{"prod/web", "prod/other"} {
		if err := controller.syncService(context.Background(), key); err != nil {
			t.Fatalf("%s: %v", key, err)
		}
	}
	if len(f.createCalls) != 0 {
		t.Fatalf("created %v", f.createCalls)
	}
	for _, name := range []string{"web", "other"} {
		svc, err := client.CoreV1().Services("prod").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(svc.Finalizers) != 0 || len(svc.Status.LoadBalancer.Ingress) != 0 {
			t.Fatalf("%s was touched: finalizers %v, ingress %v", name, svc.Finalizers, svc.Status.LoadBalancer.Ingress)
		}
	}
}

func TestClassControllerReleasesOnDeletion(t *testing.T) {
	svc := classedService(LoadBalancerClass, tcp(80, 30080))
	svc.Finalizers = []string{classFinalizer}
	now := metav1.Now()
	svc.DeletionTimestamp = &now
	f := newFake()
	seedBalancer(t, f, svc)
	controller, client := newTestClassController(t, f, svc)

	releaseService(t, controller, f, "prod/web")
	if got := f.names(); len(got) != 0 {
		t.Fatalf("load balancers left: %v", got)
	}
	if got := liveService(t, client).Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v", got)
	}
}

func TestClassControllerLeavesAServiceTheUpstreamControllerOwnsAlone(t *testing.T) {
	// A Service carrying the upstream finalizer belongs to the upstream controller. This one must
	// not touch it, whatever else it finds.
	svc := service(tcp(80, 30080))
	svc.Finalizers = []string{servicehelper.LoadBalancerCleanupFinalizer}
	f := newFake()
	seedBalancer(t, f, svc)
	controller, client := newTestClassController(t, f, svc)

	if err := controller.syncService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	if got := f.names(); len(got) != 1 {
		t.Fatalf("load balancers = %v, want them kept", got)
	}
	if got := liveService(t, client).Finalizers; len(got) != 1 || got[0] != servicehelper.LoadBalancerCleanupFinalizer {
		t.Fatalf("finalizers = %v", got)
	}
}

func TestClassControllerHandsALiveUnclassedServiceToTheUpstreamController(t *testing.T) {
	// The class was removed while this controller was not running, so the Service is live,
	// unclassed, and still carries this controller's finalizer. The upstream controller finds the
	// load balancers by name and adopts them, so deleting them here would take the Service down
	// and nothing would put them back: the upstream controller does not watch status.
	svc := service(tcp(80, 30080))
	svc.Finalizers = []string{classFinalizer}
	f := newFake()
	seedBalancer(t, f, svc)
	controller, client := newTestClassController(t, f, svc)

	if err := controller.syncService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	if got := f.names(); len(got) != 1 {
		t.Fatalf("load balancers = %v, want them kept for the upstream controller", got)
	}
	if got := liveService(t, client).Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v, want this controller's finalizer handed over", got)
	}
}

func TestClassControllerReleasesAServiceThatMovedToAnotherClass(t *testing.T) {
	// The hand-over above is for a Service that lost its class and went back to the upstream
	// controller. A Service that moved to a *different* class is served by another controller
	// instead, so this controller's load balancers have to go: nobody else will delete them, and
	// the other controller will not adopt them because it names its own.
	svc := classedService("io.cilium/l2-announcer", tcp(80, 30080))
	svc.Finalizers = []string{classFinalizer}
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "203.0.113.10"}}
	f := newFake()
	seedBalancer(t, f, svc)
	controller, client := newTestClassController(t, f, svc)

	releaseService(t, controller, f, "prod/web")
	if got := f.names(); len(got) != 0 {
		t.Fatalf("load balancers left: %v, want them released when the class moved to another controller", got)
	}
	if got := liveService(t, client).Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v", got)
	}
}

func TestReleaseHoldsTheFinalizerUntilThePlatformFinishesDeleting(t *testing.T) {
	// The platform deletes asynchronously and keeps the load balancer listed as deleting until the
	// fabric has released it. Dropping the finalizer on the accepted delete would leave a load
	// balancer billing with no Service left to retry it.
	svc := classedService(LoadBalancerClass, tcp(80, 30080))
	svc.Finalizers = []string{classFinalizer}
	now := metav1.Now()
	svc.DeletionTimestamp = &now
	f := newFake()
	seedBalancer(t, f, svc)
	controller, client := newTestClassController(t, f, svc)

	if err := controller.syncService(context.Background(), "prod/web"); !isRetry(err) {
		t.Fatalf("sync = %v, want a retry while the platform finishes deleting", err)
	}
	if got := liveService(t, client).Finalizers; len(got) != 1 || got[0] != classFinalizer {
		t.Fatalf("finalizers = %v, want the finalizer held until the delete completes", got)
	}

	f.finishDeletes()
	if err := controller.syncService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	if got := liveService(t, client).Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v", got)
	}
}

func TestReleaseKeepsTheFinalizerWhenTheDeleteFails(t *testing.T) {
	// The finalizer is the only thing that makes the delete retry. Removing it on a failure would
	// strand a load balancer that keeps billing.
	svc := classedService(LoadBalancerClass, tcp(80, 30080))
	svc.Finalizers = []string{classFinalizer}
	now := metav1.Now()
	svc.DeletionTimestamp = &now
	f := newFake()
	seedBalancer(t, f, svc)
	f.deleteErr = &brapi.Error{StatusCode: 500}
	controller, client := newTestClassController(t, f, svc)

	if err := controller.syncService(context.Background(), "prod/web"); err == nil || isRetry(err) {
		t.Fatalf("sync = %v, want a failure", err)
	}
	if got := liveService(t, client).Finalizers; len(got) != 1 || got[0] != classFinalizer {
		t.Fatalf("finalizers = %v, want the finalizer kept so the delete is retried", got)
	}
}

func TestClassControllerDoesNotCallThePlatformForAnAlreadyReleasedOptOut(t *testing.T) {
	// An opted-out Service that is already released stays classed, so it is re-synced on every node
	// change. Each of those syncs must not cost a platform call that can only answer "nothing".
	svc := classedService(LoadBalancerClass, tcp(80, 30080))
	svc.Annotations = map[string]string{AnnotationEnabled: "false"}
	f := newFake()
	controller, _ := newTestClassController(t, f, svc)

	if err := controller.syncService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	if f.listCalls != 0 {
		t.Fatalf("an opted-out Service with no finalizer cost %d platform call(s)", f.listCalls)
	}
}

func TestClassControllerDropsTheFinalizerWhenOptedOut(t *testing.T) {
	// The enabled annotation wins over the class: the load balancers go and the Service is left
	// for the other controller, so holding the finalizer would only block its deletion.
	svc := classedService(LoadBalancerClass, tcp(80, 30080))
	svc.Annotations = map[string]string{AnnotationEnabled: "false"}
	svc.Finalizers = []string{classFinalizer}
	// The Service is serving: releasing it must clear the address it advertises, or it keeps
	// showing a dead EXTERNAL-IP for good.
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "203.0.113.10"}}
	f := newFake()
	seedBalancer(t, f, svc)
	lb, recorder := newEventLB(f, "nc-1")
	controller, client := newTestClassControllerWith(t, lb, svc)

	releaseService(t, controller, f, "prod/web")
	if got := f.names(); len(got) != 0 {
		t.Fatalf("load balancers left: %v", got)
	}
	if got := liveService(t, client).Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v", got)
	}
	if got := liveService(t, client).Status.LoadBalancer.Ingress; len(got) != 0 {
		t.Fatalf("ingress = %v", got)
	}
	// Nothing else serves this class, so the Service is left with no address: say so, or it looks
	// like the controller simply stopped working.
	var optedOut int
	for _, event := range events(recorder) {
		if strings.Contains(event, reasonOptedOut) {
			optedOut++
			if !strings.Contains(event, LoadBalancerClass) {
				t.Fatalf("the opt-out event does not name the class that nothing serves: %q", event)
			}
		}
	}
	if optedOut != 1 {
		t.Fatalf("LoadBalancerOptedOut events = %d, want exactly one", optedOut)
	}
}

func TestClassControllerReleasesWhenTheClassIsGone(t *testing.T) {
	// Changing the type away from LoadBalancer makes the API server clear loadBalancerClass. The
	// upstream controller only looks for its own finalizer, so this controller has to release.
	svc := service(tcp(80, 30080))
	svc.Spec.Type = v1.ServiceTypeClusterIP
	svc.Finalizers = []string{classFinalizer}
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "203.0.113.10"}}
	f := newFake()
	seedBalancer(t, f, svc)
	controller, client := newTestClassController(t, f, svc)

	releaseService(t, controller, f, "prod/web")
	if got := f.names(); len(got) != 0 {
		t.Fatalf("load balancers left: %v", got)
	}
	if got := liveService(t, client).Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v", got)
	}
	if got := liveService(t, client).Status.LoadBalancer.Ingress; len(got) != 0 {
		t.Fatalf("ingress = %v, want the released address cleared", got)
	}
}

func TestStableNodesSkipExcludedAndDrainingNodes(t *testing.T) {
	// Readiness is deliberately not a predicate: upstream's stableNodeSetPredicates leaves it
	// out, so a NotReady node keeps its backends instead of being cut off mid-connection.
	ready := readyNode("10.0.0.1")
	excluded := readyNode("10.0.0.2")
	excluded.Labels = map[string]string{v1.LabelNodeExcludeBalancers: "true"}
	draining := readyNode("10.0.0.3")
	draining.Spec.Taints = []v1.Taint{{Key: toBeDeletedTaint}}
	notReady := readyNode("10.0.0.4")
	notReady.Status.Conditions[0].Status = v1.ConditionFalse

	controller, _ := newTestClassController(t, newFake(), ready, excluded, draining, notReady)
	got, err := controller.stableNodes()
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(got))
	for _, node := range got {
		names = append(names, node.Name)
	}
	sort.Strings(names)
	if len(names) != 2 || names[0] != "10.0.0.1" || names[1] != "10.0.0.4" {
		t.Fatalf("stable nodes = %v", names)
	}
}

func TestNodeChangesThatMatter(t *testing.T) {
	before := readyNode("10.0.0.1")
	after := before.DeepCopy()
	after.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	if nodeChanged(before, after) {
		t.Fatal("a heartbeat is not a change")
	}

	notReady := before.DeepCopy()
	notReady.Status.Conditions[0].Status = v1.ConditionFalse
	if nodeChanged(before, notReady) {
		t.Fatal("a readiness flap must not re-sync every Service")
	}

	readdressed := before.DeepCopy()
	readdressed.Status.Addresses[1].Address = "10.0.0.9"
	if !nodeChanged(before, readdressed) {
		t.Fatal("an address change is a change")
	}

	excluded := before.DeepCopy()
	excluded.Labels = map[string]string{v1.LabelNodeExcludeBalancers: "true"}
	if !nodeChanged(before, excluded) {
		t.Fatal("the exclusion label is a change")
	}
}

func TestThrottledServiceIsRetriedWhenThePlatformSays(t *testing.T) {
	// A 429 carries the platform's own Retry-After. Honouring it is what keeps the controller
	// from hammering, and a throttle is not a failure, so it must not count towards the backoff.
	f := newFake()
	f.listErr = &brapi.Error{StatusCode: 429, RetryAfter: time.Millisecond}
	controller, _ := newTestClassController(t, f, classedService(LoadBalancerClass, tcp(80, 30080)))
	eventually(t, "the informer to deliver the Service", func() bool { return controller.queue.Len() > 0 })
	drainQueue(controller)

	controller.queue.Add("prod/web")
	if !controller.processNextItem(context.Background()) {
		t.Fatal("the worker stopped")
	}
	if got := controller.queue.NumRequeues("prod/web"); got != 0 {
		t.Fatalf("a throttle counted as %d failure(s); it must not back off", got)
	}
}

func TestAnOrdinaryFailureBacksOff(t *testing.T) {
	f := newFake()
	f.listErr = &brapi.Error{StatusCode: 500}
	controller, _ := newTestClassController(t, f, classedService(LoadBalancerClass, tcp(80, 30080)))
	eventually(t, "the informer to deliver the Service", func() bool { return controller.queue.Len() > 0 })
	drainQueue(controller)

	controller.queue.Add("prod/web")
	if !controller.processNextItem(context.Background()) {
		t.Fatal("the worker stopped")
	}
	if got := controller.queue.NumRequeues("prod/web"); got != 1 {
		t.Fatalf("requeues = %d, want the Service requeued with backoff", got)
	}
}

func TestStatusOnlyUpdatesDoNotRequeue(t *testing.T) {
	// Writing status must not feed back into the queue, or every sync would schedule another.
	before := classedService(LoadBalancerClass, tcp(80, 30080))
	after := before.DeepCopy()
	after.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	controller, _ := newTestClassController(t, newFake())
	drainQueue(controller)

	controller.onServiceUpdate(before, after)
	if got := controller.queue.Len(); got != 0 {
		t.Fatalf("a status-only change queued %d Service(s)", got)
	}

	specced := before.DeepCopy()
	specced.Spec.Ports[0].Port = 8080
	controller.onServiceUpdate(before, specced)
	if got := controller.queue.Len(); got != 1 {
		t.Fatalf("a spec change queued %d Service(s), want 1", got)
	}
}

func TestAddingTheFinalizerTwiceLeavesOne(t *testing.T) {
	// Syncing again before the informer cache has caught up is the path that could add the
	// finalizer twice. metadata.finalizers is merged on patch, so the second add is harmless, but
	// it has to stay harmless: a duplicate would make the Service look like it holds two.
	f := newFake()
	controller, client := newTestClassController(t, f, classedService(LoadBalancerClass, tcp(80, 30080)))
	drainQueue(controller)

	if err := controller.syncService(context.Background(), "prod/web"); !isRetry(err) {
		t.Fatalf("first sync = %v", err)
	}
	if err := controller.syncService(context.Background(), "prod/web"); !isRetry(err) {
		t.Fatalf("second sync = %v", err)
	}
	if got := liveService(t, client).Finalizers; len(got) != 1 || got[0] != classFinalizer {
		t.Fatalf("finalizers = %v, want exactly one", got)
	}
}

func TestReporterReportsAForeignAddress(t *testing.T) {
	// The point of the reporter: the controller that owns an unclassed Service is the upstream one,
	// which never looks at status, so nothing else would notice another controller publishing its
	// own address over ours.
	f := newFake()
	svc := service(tcp(80, 30080))
	seedBalancer(t, f, svc)
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	reporter, recorder := newTestReporter(t, f, svc)

	if err := reporter.checkService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	got := events(recorder)
	if len(got) != 1 {
		t.Fatalf("events = %v, want one warning", got)
	}
	for _, want := range []string{reasonForeignIP, "192.0.2.10", "203.0.113.10", AnnotationEnabled} {
		if !strings.Contains(got[0], want) {
			t.Fatalf("event %q does not mention %q", got[0], want)
		}
	}
}

func TestReporterIsSilentWhenTheAddressIsOurs(t *testing.T) {
	f := newFake()
	svc := service(tcp(80, 30080))
	seedBalancer(t, f, svc)
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "203.0.113.10"}}
	reporter, recorder := newTestReporter(t, f, svc)

	if err := reporter.checkService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("events = %v, want none", got)
	}
}

func TestReporterIsSilentForAServiceWeDoNotServe(t *testing.T) {
	// A Service with no BoostRun load balancer has nothing to disagree with: another controller
	// serving it alone is not a fight.
	f := newFake()
	svc := service(tcp(80, 30080))
	svc.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	reporter, recorder := newTestReporter(t, f, svc)

	if err := reporter.checkService(context.Background(), "prod/web"); err != nil {
		t.Fatal(err)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("events = %v, want none", got)
	}
}

func TestReporterIgnoresAServiceThatIsGone(t *testing.T) {
	// A Service can be deleted between the status write that queued it and the sync. That is not
	// a failure: retrying it would spin on a key that will never resolve.
	reporter, recorder := newTestReporter(t, newFake())

	if err := reporter.checkService(context.Background(), "prod/web"); err != nil {
		t.Fatalf("checking a Service that no longer exists = %v, want it ignored", err)
	}
	if got := events(recorder); len(got) != 0 {
		t.Fatalf("events = %v, want none", got)
	}
}

func TestReporterWatchesStatusAndNothingElse(t *testing.T) {
	// No objects: this exercises the predicate directly, and seeding the informer would race the
	// startup Add against the queue length assertions below.
	before := service(tcp(80, 30080))
	reporter, _ := newTestReporter(t, newFake())

	specced := before.DeepCopy()
	specced.Spec.Ports[0].Port = 8080
	reporter.onServiceUpdate(before, specced)
	if got := reporter.queue.Len(); got != 0 {
		t.Fatalf("a spec change queued %d Service(s); the owning controller handles those", got)
	}

	addressed := before.DeepCopy()
	addressed.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	reporter.onServiceUpdate(before, addressed)
	if got := reporter.queue.Len(); got != 1 {
		t.Fatalf("a status change queued %d Service(s), want 1", got)
	}
}

func TestReporterIgnoresServicesThatCannotHaveAForeignAddress(t *testing.T) {
	reporter, _ := newTestReporter(t, newFake())

	clusterIP := service(tcp(80, 30080))
	clusterIP.Spec.Type = v1.ServiceTypeClusterIP
	reporter.enqueue(clusterIP)
	if got := reporter.queue.Len(); got != 0 {
		t.Fatalf("a ClusterIP Service queued %d time(s)", got)
	}

	// A LoadBalancer that is publishing nothing has nothing to disagree about, and clearing an
	// address is the most common status write there is: queueing it would cost a platform call
	// per release for no possible finding.
	unaddressed := service(tcp(80, 30080))
	reporter.enqueue(unaddressed)
	if got := reporter.queue.Len(); got != 0 {
		t.Fatalf("a LoadBalancer with no address queued %d time(s)", got)
	}

	deleting := service(tcp(80, 30080))
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	reporter.enqueue(deleting)
	if got := reporter.queue.Len(); got != 0 {
		t.Fatalf("a Service being deleted queued %d time(s)", got)
	}

	addressed := service(tcp(80, 30080))
	addressed.Status.LoadBalancer.Ingress = []v1.LoadBalancerIngress{{IP: "192.0.2.10"}}
	reporter.enqueue(addressed)
	if got := reporter.queue.Len(); got != 1 {
		t.Fatalf("a LoadBalancer publishing an address queued %d time(s), want 1", got)
	}
}

func classedService(class string, ports ...v1.ServicePort) *v1.Service {
	svc := service(ports...)
	svc.Spec.LoadBalancerClass = &class
	return svc
}

func readyNode(ip string) *v1.Node {
	n := node(ip)
	n.Name = ip
	n.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}
	return n
}

func newTestClassController(t *testing.T, f *fakeAPI, objects ...runtime.Object) (*ClassController, *fake.Clientset) {
	t.Helper()
	return newTestClassControllerWith(t, newLB(f), objects...)
}

func newTestClassControllerWith(t *testing.T, lb *loadBalancers, objects ...runtime.Object) (*ClassController, *fake.Clientset) {
	t.Helper()
	client := fake.NewClientset(objects...)
	factory := informers.NewSharedInformerFactory(client, 0)
	controller, err := newClassController(lb, client, factory.Core().V1().Services(), factory.Core().V1().Nodes(), "c")
	if err != nil {
		t.Fatalf("building the class controller: %v", err)
	}
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	factory.Start(stop)
	factory.WaitForCacheSync(stop)
	return controller, client
}

// releaseService drives a release to completion. The first sync asks the platform to delete and
// must keep the finalizer; the second runs after the platform has finished and must drop it.
func releaseService(t *testing.T, controller *ClassController, f *fakeAPI, key string) {
	t.Helper()
	if err := controller.syncService(context.Background(), key); !isRetry(err) {
		t.Fatalf("release = %v, want a retry while the platform finishes deleting", err)
	}
	f.finishDeletes()
	if err := controller.syncService(context.Background(), key); err != nil {
		t.Fatal(err)
	}
}

func newTestReporter(t *testing.T, f *fakeAPI, objects ...runtime.Object) (*Reporter, *record.FakeRecorder) {
	t.Helper()
	lb, recorder := newEventLB(f, "nc-1")
	client := fake.NewClientset(objects...)
	factory := informers.NewSharedInformerFactory(client, 0)
	reporter, err := newReporter(lb, factory.Core().V1().Services())
	if err != nil {
		t.Fatalf("building the reporter: %v", err)
	}
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	factory.Start(stop)
	factory.WaitForCacheSync(stop)
	return reporter, recorder
}

func seedBalancer(t *testing.T, f *fakeAPI, svc *v1.Service) {
	t.Helper()
	if _, err := f.CreateLoadBalancer(context.Background(), brapi.CreateRequest{
		Name: loadBalancerNamePrefix(svc) + "tcp-80", Protocol: "tcp", FrontendPort: 80,
	}, ""); err != nil {
		t.Fatal(err)
	}
	f.activate()
}

func liveService(t *testing.T, client *fake.Clientset) *v1.Service {
	t.Helper()
	svc, err := client.CoreV1().Services("prod").Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
