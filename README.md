# BoostRun Cloud Controller Manager

Provisions [BoostRun](https://boostrun.com) load balancers for Kubernetes Services of
`type: LoadBalancer`. It handles load balancers only, so it works on any Kubernetes distribution
without kubelet changes.

## Requirements

- Kubernetes 1.34 or later (tested on 1.34 to 1.37).
- Nodes are BoostRun rentals in one network cluster, and each node's `InternalIP` is the rental's
  internal IP. Check with:
  ```bash
  kubectl get nodes -o custom-columns=NAME:.metadata.name,IP:'.status.addresses[?(@.type=="InternalIP")].address'
  ```
  If they differ, set the kubelet's `--node-ip`.
- Load balancers are enabled for your organization, and you have an API key with the
  `load-balancer` role, created by an organization admin.
- No other controller serves the same LoadBalancer Services. If another one is installed (Cilium's
  LB IPAM, MetalLB), give each Service a `loadBalancerClass` so exactly one controller claims it.
  See [Running alongside another controller](#running-alongside-another-controller).

## Install

```bash
kubectl -n kube-system create secret generic boostrun-cloud-controller-manager \
  --from-literal=api-key=<API key>

helm install boostrun-cloud-controller-manager \
  oci://public.ecr.aws/boostrun/charts/boostrun-cloud-controller-manager \
  -n kube-system --set clusterName=<cluster name>
```

Without Helm:

```bash
kubectl apply -f https://github.com/boostrun/boostrun-cloud-controller-manager/releases/latest/download/install.yaml
```

If your organization has more than one network cluster, also set `networkClusterID`. See
[values.yaml](charts/boostrun-cloud-controller-manager/values.yaml) for all options.

## Usage

```yaml
apiVersion: v1
kind: Service
metadata:
  name: web
spec:
  type: LoadBalancer
  selector:
    app: web
  ports:
    - {name: http, port: 80, targetPort: 8080}
    - {name: dns, port: 53, targetPort: 5353, protocol: UDP}
```

`EXTERNAL-IP` is `<pending>` until the load balancer is ready, usually within a minute. If it stays
pending, run `kubectl describe service web` to see the reason.

- Each Service port is a separate BoostRun load balancer, billed and counted against your
  organization's limit. All ports of a Service share one IP address.
- In the platform they are named `k8s-<service UID>-<protocol>-<port>`.
- To keep an address across a delete and recreate, set `spec.loadBalancerIP` to it. Services that
  set the same address share it, as long as their ports differ.
- To remove a node from every load balancer, label it
  `node.kubernetes.io/exclude-from-external-load-balancers=true`.

### Annotations

| Annotation | Values | Default |
|---|---|---|
| `loadbalancer.boostrun.com/enabled` | `true`, `false` | `true` |
| `loadbalancer.boostrun.com/healthcheck-type` | `tcp`, `http`, `none` | `tcp` (UDP ports are not checked) |
| `loadbalancer.boostrun.com/healthcheck-path` | Path for `http` checks | `/` |
| `loadbalancer.boostrun.com/healthcheck-timeout-ms` | 501 to 60000 | `2000` |
| `loadbalancer.boostrun.com/network-cluster-id` | Network cluster ID | `networkClusterID`, or your only network cluster |
| `loadbalancer.boostrun.com/ip-family` | `ipv4`, `ipv6` | The Service's first IP family |

Set `enabled: "false"` to stop BoostRun serving a Service. Setting it on a Service that is already
serving **deletes its load balancers** and clears its `EXTERNAL-IP`. Setting it back to `true`
creates new ones, which may get a different address. `spec.loadBalancerIP` keeps the address only
if it is still free or held by your organization. Any other value is reported as an event and the
Service is still served.

On a Service **without** a `loadBalancerClass`, opting out leaves it to whichever other controller
claims unclassed Services. On a Service with `loadBalancerClass: boostrun.com/netris` nothing else
claims it — no other controller serves that class — so it has no `EXTERNAL-IP` until you remove the
annotation or change the class. The controller reports an event saying so rather than leaving it
pending with no explanation.

The network cluster and IP family can't change after creation. Recreate the Service to change them.

### Not supported

These are rejected with an event on the Service:

- `externalTrafficPolicy: Local`. The load balancer sits outside the cluster and health checks the
  backend nodes, so it cannot keep traffic on the node that holds the endpoint, and there is no
  client IP to preserve. Use `Cluster`. If you need local-only endpoints or client IP preservation,
  serve that Service with Cilium instead (a `CiliumLoadBalancerIPPool` with
  `loadBalancerClass: io.cilium/l2-announcer`), which keeps traffic on the node. This controller is
  for load balancers that are reachable from outside the network.
- `loadBalancerSourceRanges`. The load balancer can't enforce it, so restrict access in the
  cluster instead (for example with a NetworkPolicy). Adding it to a Service that is already
  serving **disables its load balancers**, though `EXTERNAL-IP` still shows the address; removing
  it enables them again.
- SCTP.
- `allocateLoadBalancerNodePorts: false` without explicit node ports. Each port needs a NodePort.

Dual-stack Services get an address for their first IP family only. Services with a
`loadBalancerClass` other than `boostrun.com/netris` are ignored.

### Running alongside another controller

Two load balancer controllers can run in one cluster, but each Service must be claimed by exactly
one of them. When two claim the same Service they both write `status.loadBalancer.ingress`, so the
Service ends up advertising an address that one of them does not serve.

Claim a Service for BoostRun with `spec.loadBalancerClass`:

```yaml
spec:
  type: LoadBalancer
  loadBalancerClass: boostrun.com/netris
```

Services **without** a class are still served by this controller, so nothing changes on a cluster
where it is the only one. On a cluster that also runs another controller, unclassed Services are
contested: Cilium's LB IPAM and MetalLB both claim unclassed Services by default. Either give every
Service a class, or restrict the other controller to its own.

| `loadBalancerClass` | Served by |
|---|---|
| unset | this controller, and any other controller that claims unclassed Services |
| `boostrun.com/netris` | this controller only |
| anything else | the controller that owns that class |

The class names the **backend**, not the controller: `netris` is the fabric these load balancers are
provisioned into. If another backend is added it gets its own class, so a class that names a
different backend than the Service's network cluster is a mistake this controller can report rather
than provision.

The field is immutable once set, and Kubernetes clears it when the Service stops being of
`type: LoadBalancer`, so decide before creating the Service.

If another controller publishes an address for a Service this controller serves, it reports a
`LoadBalancerForeignIP` warning event naming both addresses. Restrict the other controller, or set
`loadbalancer.boostrun.com/enabled: "false"` on the Service to delete its BoostRun load balancer
and leave the Service to the other controller.

The report comes from a third controller, `boostrun-foreign-ip-reporter`, which watches
`status.loadBalancer` on every `type: LoadBalancer` Service and writes nothing but events. It has to
be separate: the controller that owns a Service is the only one that would notice, and for an
unclassed Service that is the upstream controller, which compares spec and the node set and never
looks at status — so an overwrite would otherwise go unnoticed until something unrelated re-synced
the Service, which on a quiet cluster can be days.

## Troubleshooting

```bash
kubectl describe service <name>
kubectl -n kube-system logs -l app.kubernetes.io/name=boostrun-cloud-controller-manager
```

| Message | Fix |
|---|---|
| `... one of your active rentals` | A node's `InternalIP` is not its rental's internal IP. See Requirements. |
| `several network clusters` | Set `networkClusterID` or the `network-cluster-id` annotation. |
| `You have reached the limit` | Your organization has no load balancers left. Each Service port uses one. |
| `requested address ... is not available` | The `spec.loadBalancerIP` address is taken or isn't yours. |
| `platform API returned 401` or `403` | The API key is wrong, revoked, or lacks the `load-balancer` role. |
| `another load balancer controller is publishing EXTERNAL-IP` | Two controllers serve this Service. Stop the other one claiming it, or set `enabled: "false"` to delete the BoostRun load balancer — but not on a classed Service, where nothing else would serve it. |
| `the platform has not finished deleting the load balancer` | The delete is stalled, not merely slow. Check the load balancer on the platform. |
| Service stuck in `Terminating` | It holds a finalizer that needs the controller. See Upgrade and uninstall. |

If nothing happens at all, the Service has a `loadBalancerClass` this controller does not serve, or
the controller is not running: check its logs. An image newer than its chart is a third case — the
chart's `--controllers` list is what enables the class controller and the reporter, so an old chart
starts cleanly and silently ignores every classed Service.

## Upgrade and uninstall

Upgrade with `helm upgrade` or by applying the new `install.yaml`. Existing load balancers are kept.
Upgrade the chart and the image together: the chart passes
`--controllers=service-lb-controller,boostrun-class-service-controller,boostrun-foreign-ip-reporter`,
and an image built before those controllers existed does not know the names, so it refuses to start.

Delete your LoadBalancer Services before uninstalling. Otherwise their load balancers keep running,
and keep being billed, until you delete them in the platform.

Removing `loadBalancerClass` from a live Service hands it back to the upstream controller rather
than deleting its load balancers: that controller finds them by name and adopts them, so deleting
them would take the Service down and nothing would put it back. The Service reports
`LoadBalancerHandedOver` when this happens. It relies on `service-lb-controller` being enabled,
which it is by default; drop it from `--controllers` and a handed-over Service keeps load
balancers nothing manages.

Deleting a Service waits for the platform. The delete is asynchronous — the platform keeps the load
balancer listed as `deleting` until the fabric has released it — so the finalizer, whichever
controller holds it, comes off only once the load balancer is really gone. A finalizer that came off
on the accepted request would leave a load balancer billing with nothing left to retry it. The
retry backs off, and after a minute the Service reports a `Warning` instead of routine progress, so a
delete that is not completing is something alerting can see. A Service that stays `Terminating` therefore means the delete has not completed, and that is
worth looking at. If the controller is not running when such a Service is deleted, it stays
`Terminating` too. Remove the finalizer with
`kubectl patch service <name> --type=merge -p '{"metadata":{"finalizers":null}}'`, then delete its
load balancers in the platform, because nothing else will.

## Security and license

Report vulnerabilities as described in [SECURITY.md](SECURITY.md). Release images are signed with
cosign. Licensed under [Apache 2.0](LICENSE).
