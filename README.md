# EdgeCDN-X CoreDNS Plugin

`edgecdnx` is a CoreDNS plugin that routes DNS queries to EdgeCDN-X locations using Kubernetes CRDs and request metadata.

It supports:
- Dynamic `DNSEndpoint` routing for `A` and `AAAA` queries
- Direct answers from `Simple` DNSEndpoint targets
- `Simple`, `Weighted`, `Failover`, `Geolocation`, and `RoundRobin` routing policies
- DNS record types `A`, `AAAA`, `CNAME`, `TXT`, `MX`, `SRV`, and `NS`
- Configurable dynamic answers as `A`/`AAAA` or `CNAME`
- Alternate response mode for gRPC-originated requests detected from incoming context metadata
- Direct node resolution for hostnames in the form `node.location.node.service`
- Prefix-list routing (IP/CIDR to location)
- Geo metadata lookup fallback when no prefix match is found
- Hash-based node selection with health-aware filtering, spanning child locations
- Parent location fallback, followed by configured fallback locations, when a primary location has no healthy node
- Authoritative zone responses for configured Zone CRDs (SOA/NS and related behavior)
- NS referrals for delegated subdomains of configured zones

## DNSEndpoint Types

### Namespace And Project Isolation

The Corefile `namespace` directive is optional. When omitted, the shared informer
factory watches Locations, PrefixLists, Zones, and DNSEndpoints in all namespaces.
An explicit `namespace edgecdnx` restricts PrefixLists, Zones, and DNSEndpoints
to that namespace. Locations are watched in all namespaces so explicitly shared
Locations remain discoverable. All-namespace mode requires cluster-wide `get`,
`list`, and `watch` permissions for those CRDs. With an explicit namespace, the
plugin still requires cluster-wide `get`, `list`, and `watch` permissions for
Locations; the other three CRDs can remain namespace-scoped.

Locations are stored by namespace/name. The selected DNSEndpoint's namespace and
`spec.project.name` constrain weighted, round-robin, geolocation, prefix routing,
and failover selection. A Location in another namespace or Project is eligible
only when its `spec.sharing` grants the DNSEndpoint's source project access.
`allProjects` grants access to all projects; entries in `projects` identify
individual projects, with an omitted namespace meaning the Location's namespace.
Sharing grants routing use only, not ownership or management permissions.
Parent, child, and fallback Location references remain scoped to the owning
Location's namespace and Project. Prefix-list discovery remains scoped to the
DNSEndpoint's source namespace and Project, while a discovered destination may be
an authorized shared Location. Prefix tables include namespace and Project in
their identity, so identical labels and CIDRs in different tenants do not
collide. Label selectors still narrow authorized results; labels do not grant
access.

Populate `spec.project.name` consistently on tenant resources. Legacy resources
without a Project reference can match only other unowned resources in the same
namespace; they do not match Project-owned resources. Missing references do not
provide isolation between legacy tenants sharing one namespace.

Kubernetes resource names can repeat across namespaces, but DNS queries carry no
namespace or Project identifier. Each served Zone domain and each normalized
DNSEndpoint `(DNS name, record type)` must therefore be unique across the resources
watched by one plugin instance. Conflicting DNS identities return SERVFAIL rather
than selecting an arbitrary tenant. Informer updates or deletions restore the
remaining unambiguous owner automatically. Distinct record types for one DNS name
are supported; multiple values of one type belong in a single endpoint's targets.

For example, omit `namespace` to serve all tenant namespaces:

```txt
edgecdnx . {
  soa ns1.example.com.
  ns ns1.example.com.
  recordttl 60
}
```

DNSEndpoint lookups use an atomically published, immutable map snapshot and do not
acquire the manager's shared mutex. Informer add, update, and delete events
serialize writes, copy the map, and publish the replacement. Each event costs
O(number of endpoints); existing readers can finish using the previous snapshot.
Lookup keys contain a normalized DNS name and numeric query type. The serving
path retains the endpoint entry and selects directly through its scheduling
state, without a second normalization, map lookup, or manager lock. Round-robin
still uses an atomic counter; smooth weighted round robin uses an entry-local
mutex. Same-key updates preserve scheduling progress; renamed or recreated
endpoints start with fresh state. In-flight requests can finish with old entries.
Endpoint configuration returned by the manager is read-only, including nested
maps, slices, and pointers.

Snapshots also index normalized endpoint names independently of record type.
Negative responses use this index to distinguish NXDOMAIN from NODATA with an
expected O(1) lookup, without scanning endpoints or taking reader locks. The index
is rebuilt before publication, uses O(unique names) additional memory, and retains
a name until its last endpoint record type is removed.

RoundRobin and Weighted endpoints cache their sorted matching locations and
weights on the internal endpoint entry. Warm target lookups use atomic loads,
without scanning locations, compiling selectors, sorting, or allocating.
Location add/delete events and changes to labels or spec advance a routing
revision; each endpoint lazily rebuilds its cache on the next query. Status-only
updates retain the cache, and health filtering still reads current location data.
Endpoint updates create a fresh cache so selector changes take effect immediately.
Concurrent cache misses for an entry share one rebuild. In-flight queries may
finish with the previous target list while an update is being published.
Weighted scheduling and health-aware node selection still have their existing
costs; this cache optimizes target discovery, not the entire DNS query.

Geolocation endpoints also cache eligible locations and compiled GeoLookup scoring
data using the same routing revision. Eligibility requires at least one node group
whose labels, merged over the location labels, match `routeSelector`. Locations
without node groups remain ineligible, including for a nil selector. Warm queries
do not merge labels or evaluate selectors for GeoLookup eligibility, and read each
required metadata value once per request. Scores and the winning location are not
cached: each request scores the eligible candidates and randomly breaks ties using
`geoLookup.weight`. Zero-weight locations are excluded from weighted ties when
positive weights exist; all-zero ties choose uniformly.
Scoring compares final totals, including value-specific weights and negative
modifiers, rather than intermediate totals. A `default` attribute contributes
without metadata; other attributes require a nonempty matching metadata value.
Node-group targeting within the selected location remains supported, and node
selection still evaluates the selector and current health data.

The plugin implements the `DNSEndpoint` CRD routing modes and record types defined by the API schema:

### CNAME answers

When no endpoint matches the requested type, lookup checks for a CNAME at the
same name before trying wildcard endpoints. Wildcard lookups also accept CNAMEs.
Thus `A`, `AAAA`, and other queries for an alias return its CNAME rather than
NXDOMAIN, following RFC 1034 section 3.6.2.

The response follows locally served CNAME targets and includes available records
of the requested type. Explicit `CNAME` and `ANY` queries return the alias without
following it. External targets are left to the recursive resolver; an external
target without a local address record does not make the alias nonexistent.
Missing local targets retain NXDOMAIN, while existing local names without the
requested type return NODATA. CNAME loops and chains exceeding 16 names return
SERVFAIL.

### Subdomain delegation

A `Simple` NS DNSEndpoint below a served Zone delegates that name and its
descendants. The plugin returns a non-authoritative referral with the NS records
in the authority section, rather than answering parent-zone records below the
cut. NS records at the Zone apex and wildcard NS endpoints are not cuts. When
the child Zone is also served locally, queries to it use the child Zone; DS
queries at its apex use the parent when the parent has a delegation.

For example, create a DNSEndpoint referencing the `tbotech.sk` Zone:

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: demo-ns
  namespace: tbotech
spec:
  project:
    name: tbotech
  zone:
    name: tbotech.sk
  dnsName: demo.tbotech.sk
  recordType: NS
  routingPolicy: Simple
  recordTTL: 300
  targets:
    - ns1.randomnsserver.com.
```

Configure the target nameserver to serve the child zone. For nameservers inside
the parent zone, configure their A and/or AAAA addresses as `Simple` DNSEndpoints;
the plugin includes these as glue in referrals. In particular, nameservers inside
the delegated child need glue to avoid a circular resolution dependency. This
plugin does not provide signed delegations: DS queries at a cut return an
unsigned parent-side NODATA response.

Zone metadata, SOA records, and conflicts are published in an immutable atomic
snapshot. A request loads the zone snapshot once and checks ancestor names with
map lookups, reusing the result for conflict detection, delegation, and local
zone answers without reader locks or scans over configured zones. NS and glue
records are compiled when endpoint snapshots are published, not during queries.
Endpoint updates rebuild compiled delegations, including glue dependencies.
Delegation lookup skips immediately when no NS endpoints or conflicts exist;
otherwise it walks label boundaries without allocating ancestor lists.

### Routing policies

| Policy | Purpose | Typical fields |
| --- | --- | --- |
| `Simple` | Return `spec.targets` directly, using `spec.recordType` and `spec.recordTTL`. | `targets`, `recordType`, `recordTTL` |
| `Weighted` | Select a matching location or node set using `routeSelector` and location weights. | `routeSelector`, `recordType`, `recordTTL` |
| `Failover` | Prefer the primary location named in `spec.targets[0]`, then fall back through healthy alternatives in that location's `fallbackLocations` or configured hierarchy. | `targets`, `routeSelector`, `recordType`, `recordTTL` |
| `Geolocation` | Resolve the best location from `routeSelector` using prefix routing or geo metadata. | `routeSelector`, `recordType`, `recordTTL` |
| `RoundRobin` | Rotate through matching locations in a deterministic round-robin sequence. | `routeSelector`, `recordType`, `recordTTL` |

### Routing policy examples

The examples below live under [examples/dnsendpoint-routing](examples/dnsendpoint-routing) and each policy has its own subfolder.

#### Node-group targeting inside a location

This pattern is useful when a single `Location` contains multiple node groups, each with different labels, and you want the DNSEndpoint to match only a subset of the node groups.

The selection is made by combining location labels with node-group labels before evaluating `routeSelector`.

See: [examples/dnsendpoint-routing/node-groups-targeting/nodegroup-targeting-dnsendpoint.yaml](examples/dnsendpoint-routing/node-groups-targeting/nodegroup-targeting-dnsendpoint.yaml)

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: nodegroup-targeting-demo
  namespace: edgecdnx
spec:
  dnsName: app.example.com
  routingPolicy: Geolocation
  recordTTL: 60
  recordType: A
  routeSelector:
    matchLabels:
      project: tbotech
      role: edge
---
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: Location
metadata:
  name: us-east
  labels:
    edgecdnx.com/routing-instance: edgecdnx
    project: tbotech
spec:
  geoLookup:
    weight: 100
    attributes:
      geoip/continent/code:
        weight: 1000
        values:
          - value: NA
          - value: SA
  nodeGroups:
    - name: edge
      labels:
        role: edge
      nodes:
        - name: us-east-edge-1
          ipv4: 198.51.100.41
    - name: ingress
      labels:
        role: ingress
      nodes:
        - name: us-east-ingress-1
          ipv4: 198.51.100.42
    - name: cache
      labels:
        role: cache
      nodes:
        - name: us-east-cache-1
          ipv4: 198.51.100.43
```

This makes the endpoint select only the `edge` node group in the `us-east` location, while ignoring `ingress` and `cache` nodes in the same location.

#### Simple

Use `Simple` for explicit static targets.

See: [examples/dnsendpoint-routing/simple/simple-dnsendpoint.yaml](examples/dnsendpoint-routing/simple/simple-dnsendpoint.yaml)

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: simple-demo
  namespace: edgecdnx
spec:
  dnsName: app.example.com
  routingPolicy: Simple
  recordTTL: 60
  recordType: A
  targets:
    - 203.0.113.10
    - 203.0.113.11
```

#### Weighted

Use `Weighted` when response selection should prefer some matching locations over others based on weighting metadata.

See: [examples/dnsendpoint-routing/weighted/weighted-dnsendpoint.yaml](examples/dnsendpoint-routing/weighted/weighted-dnsendpoint.yaml)

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: weighted-demo
  namespace: edgecdnx
spec:
  dnsName: app.example.com
  routingPolicy: Weighted
  recordTTL: 60
  recordType: A
  routeSelector:
    matchLabels:
      project: tbotech
      edgecdnx.com/region: us-east
```

#### Failover

Use `Failover` to prefer a primary location and move to healthier alternatives when needed. In this implementation, the first entry in `spec.targets` is treated as a `Location` name, not a literal DNS hostname.

See: [examples/dnsendpoint-routing/failover/failover-dnsendpoint.yaml](examples/dnsendpoint-routing/failover/failover-dnsendpoint.yaml)

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: failover-demo
  namespace: edgecdnx
spec:
  dnsName: app.example.com
  routingPolicy: Failover
  recordTTL: 60
  recordType: A
  targets:
    - us-east
  routeSelector:
    matchLabels:
      project: tbotech
```

#### Geolocation

Use `Geolocation` to choose a location based on `routeSelector`, prefix routing, or geo metadata lookup. The `Location.spec.geoLookup.attributes` map can include CoreDNS GeoIP metadata such as `geoip/continent/code` with a weight of `1000` for the matching continent values. The special `default` attribute always matches for an eligible location, regardless of request metadata, and adds its weight to that location's score. Use it to give a location a baseline score while still allowing matching geo attributes to add to its score.

See: [examples/dnsendpoint-routing/geolocation/geolocation-dnsendpoint.yaml](examples/dnsendpoint-routing/geolocation/geolocation-dnsendpoint.yaml)

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: geolocation-demo
  namespace: edgecdnx
spec:
  dnsName: app.example.com
  routingPolicy: Geolocation
  recordTTL: 60
  recordType: A
  routeSelector:
    matchLabels:
      project: tbotech
      edgecdnx.com/region: us-east
---
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: Location
metadata:
  name: us-east
  labels:
    edgecdnx.com/routing-instance: edgecdnx
    project: tbotech
    edgecdnx.com/region: us-east
spec:
  weight: 100
  geoLookup:
    weight: 100
    attributes:
      default:
        weight: 1
      geoip/continent/code:
        weight: 1000
        values:
          - value: NA
          - value: SA
  fallbackLocations:
    - eu-central
  nodeGroups:
    - name: default
      nodes:
        - name: us-east-node-1
          ipv4: 198.51.100.21
```

#### RoundRobin

Use `RoundRobin` to rotate across multiple matching locations or node groups in a stable sequence.

See: [examples/dnsendpoint-routing/roundrobin/roundrobin-dnsendpoint.yaml](examples/dnsendpoint-routing/roundrobin/roundrobin-dnsendpoint.yaml)

```yaml
apiVersion: infrastructure.edgecdnx.com/v1alpha1
kind: DNSEndpoint
metadata:
  name: roundrobin-demo
  namespace: edgecdnx
spec:
  dnsName: app.example.com
  routingPolicy: RoundRobin
  recordTTL: 60
  recordType: A
  routeSelector:
    matchLabels:
      project: tbotech
      edgecdnx.com/site: edge
```

### Supported record types

`DNSEndpoint.spec.recordType` supports:

- `A`
- `AAAA`
- `CNAME`
- `TXT`
- `MX`
- `SRV`
- `NS`

These values are validated by the CRD and are used when building DNS responses or validating target data for `Simple` and rule-driven endpoints.

## How It Works

For each DNS query:

1. If query type is `A` or `AAAA`:
- First check for a direct node request matching `nodename.location.node.service.`.
  - Validate that the referenced `DNSEndpoint` exists.
  - Load the referenced `Location`.
  - Find the named node inside a node group matching the endpoint's route selector.
  - Return an authoritative `A` or `AAAA` answer pointing at that node.
- Try to map `qname` and query type to a `DNSEndpoint` CRD.
- For a `Simple` endpoint, return `spec.targets` directly using `spec.recordType` and `spec.recordTTL`.
- For a `Geolocation` endpoint, determine a location using `spec.routeSelector`:
  - First from prefix routing (`PrefixList` CRDs using source IP or EDNS client subnet).
  - If prefix is missing or cache type is not available there, use geo lookup.
- If the location has active Prometheus alerts (`status.alerts` is non-empty), skip it and try fallback locations instead.
- Build the candidate node pool for the chosen location:
  - Include all nodes in node groups that match `spec.routeSelector` and are not in maintenance mode. The selector is matched against the location labels combined with the node group labels.
  - Also include nodes from **child locations** (locations whose `spec.parent` equals the chosen location), provided the child location itself is not in maintenance mode and has no active alerts.
  - For child locations, `spec.routeSelector` is matched against the child location labels combined with the child node group labels.
  - Use deterministic hash on query name to select a node.
  - Enforce IPv4/IPv6 health condition based on query type.
  - Skip nodes with active Prometheus alerts (`status.nodeStatus[node].alerts` is non-empty); try next node in hash order.
- If no healthy node is found in the candidate pool:
  - If the chosen location has a `spec.parent`, try that parent location next (same hash/filter logic).
  - If the parent also has no healthy node, continue with the parent's `spec.fallbackLocations`.
  - Otherwise (no parent), iterate the chosen location's `spec.fallbackLocations` directly.
  - Choose response mode:
    - Use `DNSResponseType` by default.
    - If gRPC incoming metadata is present in request context, use `GRPCResponseType` instead.
  - Return either:
    - `A` or `AAAA` with the selected node IP when response type is `A_AAAA`
    - `CNAME` to `node_name.location.node.original-request.` when response type is `CNAME`

2. Otherwise (or if no matching DNSEndpoint):
- Fall back to zone-authoritative behavior backed by `Zone` CRDs.
- Return:
  - `NXDOMAIN` (+ SOA in authority section) if name does not exist
  - `NODATA` style response (empty answer + SOA in authority) if name exists but no RR of requested type
  - Normal answer when matching records exist

3. If this plugin cannot answer, request is passed to the next plugin in chain.

## Dependencies and Inputs

This plugin watches EdgeCDN-X CRDs via Kubernetes dynamic informers:
- `dnsendpoints`
- `locations`
- `prefixlists`
- `zones`

A working Kubernetes client configuration is required (`controller-runtime` `GetConfigOrDie()`), typically from in-cluster config or kubeconfig in the environment.

## Corefile Configuration

Syntax:

```txt
edgecdnx [ZONES...] {
  namespace <k8s-namespace>
  soa <primary-nameserver>
  ns <ns-hostname>
  ns <ns-hostname>
  recordttl <seconds>
  dnsresponsetype <CNAME|A_AAAA>
  grpcresponsetype <CNAME|A_AAAA>
}
```

Directives:

| Directive | Required | Default | Description |
| --- | --- | --- | --- |
| `namespace` | No | all namespaces | Restrict PrefixList, Zone, and DNSEndpoint informers; Location discovery remains cluster-wide for sharing. |
| `soa` | Yes | none | SOA MNAME used when crafting SOA records. A name without a trailing dot is relative to each zone; a trailing-dot name is absolute. |
| `ns` | Recommended (repeatable) | empty | Adds an NS record for each served zone. Format: `ns <hostname>`. No glue A records are generated. |
| `recordttl` | No | `60` | Fallback TTL for generated node answers when a DNSEndpoint does not specify one. |
| `dnsresponsetype` | No | `A_AAAA` | Allowed values: `CNAME`, `A_AAAA`. Used for normal DNS-originated dynamic responses. |
| `grpcresponsetype` | No | `CNAME` | Allowed values: `CNAME`, `A_AAAA`. Parsed and stored in plugin state. |

Notes:
- `dnsresponsetype` and `grpcresponsetype` are validated and set in plugin configuration.
- Normal dynamic geolocation routing uses `dnsresponsetype`.
- If gRPC metadata is present in the incoming request context, dynamic geolocation routing uses `grpcresponsetype` instead.
- `CNAME` responses use the target format `node_name.location.node.original-request.`.
- Direct node requests matching `nodename.location.node.service.` always return `A` or `AAAA` from the resolved node IP.
- Values are case-insensitive in Corefile input (converted to uppercase before validation).

Example:

```txt
.:53 {
  errors
  health
  ready

  edgecdnx . {
    namespace edgecdnx
    soa ns1
    ns ns1.edge.example.com.
    ns ns2.edge.example.com.
    recordttl 60
    dnsresponsetype A_AAAA
    grpcresponsetype CNAME
  }

  prometheus :9153
  forward . 1.1.1.1 8.8.8.8
  cache 30
  reload
}
```

## Build and Patch Workflow

This repository builds a patched CoreDNS that includes `edgecdnx` in the directive list and plugin registry.

### Local Build

```bash
make build
```

If you use a local `go.work` (for example, to include the adjacent controller
checkout), add the extracted CoreDNS module to it before building:

```bash
make patch
go work use ./coredns-1.14.2
make build
```

Otherwise Go reports that the plugin module does not contain the
`coredns-1.14.2` package. Use the directory matching `COREDNS_VERSION` if
overriding the version. Keep workspace mode enabled when testing unreleased
controller changes; `GOWORK=off` instead uses the published controller dependency.

What this does:
- Downloads CoreDNS source tarball for configured version
- Extracts source
- Applies patch from `patches/<version>/coredns.patch`
- Updates CoreDNS version string with `-edgecdnx-<gitsha|dev>` suffix
- Builds CoreDNS binary in `coredns-<version>/coredns`

Useful targets:

```bash
make download
make extract
make patch
make clean
```

### Container Image

The provided Dockerfile expects a built `coredns` binary in repository root:

```bash
cp coredns-1.14.1/coredns ./coredns
docker build -t edgecdnx-coredns:local .
```

Runtime details:
- Runs as non-root (distroless base)
- Grants `cap_net_bind_service` to bind DNS port 53
- Exposes `53/tcp` and `53/udp`

## Readiness and Operational Notes

- Plugin readiness is tied to informer sync for Zone, Service, and PrefixList watchers.
- If informers have not synced yet, CoreDNS `ready` integration will report not ready for this plugin.
- Logging uses CoreDNS plugin logger under `edgecdnx*` prefixes.

## Error Behavior

- Invalid Corefile directive arguments return plugin startup errors.
- Invalid `dnsresponsetype`/`grpcresponsetype` values are rejected at startup.
- Direct node requests fall through to the next plugin if the referenced service, location, or node cannot be resolved.
- On routing failures (service not found, geolookup failure, no healthy nodes), plugin falls through to next handler where applicable.

## Metrics

A Prometheus counter vector is defined:
- `coredns_edgecdnx_request_count_total{server="..."}`

At present, the counter is declared but not incremented in request handling code.

## Troubleshooting

### Plugin does not appear in CoreDNS

- Ensure patch was applied (`patches/1.14.1/coredns.patch`).
- Confirm rebuilt binary is used at runtime.
- Verify `edgecdnx` appears in patched CoreDNS plugin list.

### Startup panic or config errors

- Validate required directives are set with arguments:
  - `soa`
- If `namespace` is present, supply exactly one valid Kubernetes namespace name; omit the directive to watch all namespaces.
- Check each `ns` line has exactly 1 argument (the nameserver hostname).
- Check `recordttl` is an integer.
- Check response type values are one of `CNAME`, `A_AAAA`.

### Unexpected fallback to next plugin

- Verify Service CRD domain/host alias exactly matches queried FQDN.
- Verify Location has node group matching Service cache.
- Verify health conditions for selected `A`/`AAAA` path.
- Verify PrefixList destination location exists.
- Check `status.alerts` on the Location — any active Prometheus alert causes the location to be skipped and fallback locations to be tried.
- Check `status.nodeStatus[node].alerts` on each node — any active Prometheus alert on a node removes it from the candidate pool for that request.

### Direct node hostname does not resolve

- Query name must match `nodename.location.node.service.` exactly.
- The `service` suffix must resolve to an existing Service CRD domain or host alias.
- The referenced location must exist.
- The referenced node must exist inside the location node group matching the service cache.

### Unexpected CNAME instead of A or AAAA

- Check `dnsresponsetype` in Corefile for normal DNS-originated requests.
- Check `grpcresponsetype` for requests that carry gRPC incoming metadata in context.

## Development

Minimum toolchain:
- Go `1.25.x`
- `make`
- `patch`
- `curl`
- Docker (optional, for image build)

Basic checks:

```bash
go test ./...
```

## License

See project-level licensing in this repository or organization policy.
