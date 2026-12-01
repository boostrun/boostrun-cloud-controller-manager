// Command boostrun-cloud-controller-manager is a cloud-controller-manager that provides Services of
// type LoadBalancer through the BoostRun platform load balancer API.
//
// It runs two controllers: service-lb-controller, the upstream one, which serves Services whose
// loadBalancerClass is unset, and boostrun-class-service-controller, which serves Services that
// ask for it with loadBalancerClass: boostrun.com/netris. The platform does not implement node
// lifecycle, zones or routes, so no other controller is enabled.
package main

import (
	"context"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/util/wait"
	cloudprovider "k8s.io/cloud-provider"
	"k8s.io/cloud-provider/app"
	"k8s.io/cloud-provider/app/config"
	"k8s.io/cloud-provider/names"
	"k8s.io/cloud-provider/options"
	"k8s.io/component-base/cli"
	cliflag "k8s.io/component-base/cli/flag"
	_ "k8s.io/component-base/logs/json/register"
	_ "k8s.io/component-base/metrics/prometheus/clientgo"
	_ "k8s.io/component-base/metrics/prometheus/version"
	controllermanagerapp "k8s.io/controller-manager/app"
	"k8s.io/controller-manager/controller"
	"k8s.io/klog/v2"

	"github.com/boostrun/boostrun-cloud-controller-manager/internal/provider"
)

func main() {
	ccmOptions, err := options.NewCloudControllerManagerOptions()
	if err != nil {
		klog.Fatalf("unable to initialize command options: %v", err)
	}
	fss := cliflag.NamedFlagSets{}
	command := app.NewCloudControllerManagerCommand(
		ccmOptions, cloudInitializer, controllerInitializers(),
		names.CCMControllerAliases(), fss, wait.NeverStop)
	os.Exit(cli.Run(command))
}

// controllerInitializers adds the class controller to the ones the controller manager knows, so
// it is selected with --controllers and, like them, runs only on the leader.
func controllerInitializers() map[string]app.ControllerInitFuncConstructor {
	initializers := make(map[string]app.ControllerInitFuncConstructor, len(app.DefaultInitFuncConstructors)+1)
	for name, initializer := range app.DefaultInitFuncConstructors {
		initializers[name] = initializer
	}
	initializers[provider.ClassControllerName] = app.ControllerInitFuncConstructor{
		InitContext: app.ControllerInitContext{ClientName: provider.ClassControllerName},
		Constructor: startClassController,
	}
	return initializers
}

func startClassController(initContext app.ControllerInitContext, completedConfig *config.CompletedConfig, cloud cloudprovider.Interface) app.InitFunc {
	return func(ctx context.Context, controllerContext controllermanagerapp.ControllerContext) (controller.Interface, bool, error) {
		bccm, ok := cloud.(*provider.Cloud)
		if !ok {
			return nil, false, fmt.Errorf("the class controller needs the %s cloud provider, got %T",
				provider.ProviderName, cloud)
		}
		classController, err := bccm.NewClassController(
			completedConfig.ClientBuilder.ClientOrDie(initContext.ClientName),
			completedConfig.SharedInformers.Core().V1().Services(),
			completedConfig.SharedInformers.Core().V1().Nodes(),
			completedConfig.ComponentConfig.KubeCloudShared.ClusterName,
		)
		if err != nil {
			return nil, false, err
		}
		go classController.Run(ctx, int(completedConfig.ComponentConfig.ServiceController.ConcurrentServiceSyncs))
		return classController, true, nil
	}
}

func cloudInitializer(config *config.CompletedConfig) cloudprovider.Interface {
	cloudConfig := config.ComponentConfig.KubeCloudShared.CloudProvider
	cloud, err := cloudprovider.InitCloudProvider(cloudConfig.Name, cloudConfig.CloudConfigFile)
	if err != nil {
		klog.Fatalf("cloud provider could not be initialized: %v", err)
	}
	if cloud == nil {
		klog.Fatalf("cloud provider is nil")
	}
	return cloud
}
