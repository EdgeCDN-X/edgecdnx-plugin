package edgecdnxplugin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"

	infrastructurev1alpha1 "github.com/EdgeCDN-X/edgecdnx-controller/api/v1alpha1"
	"github.com/coredns/coredns/plugin"
	"github.com/coredns/coredns/plugin/pkg/log"
	"github.com/coredns/coredns/request"
	"github.com/miekg/dns"
)

var nodeLocationEndpointPattern = regexp.MustCompile(`^([^.]+)\.([^.]+)\.node\.(.+)\.$`)

// Example is an example plugin to show how to write a plugin.
type EdgeCDNX struct {
	Next                     plugin.Handler
	ZoneManager              *ZoneManager
	DNSEndpointManager       *DNSEndpointManager
	PrefixListRoutingManager *PrefixListRoutingManager
	LocationManager          *LocationManager
}

type EdgeCDNXResponseWriter struct {
}

type nodeDNSResolution struct {
	recordType uint16
	ip         net.IP
	cname      string
}

func resolveNodeDNSResolution(node infrastructurev1alpha1.NodeSpec, locationName, nodeGroupName, baseDomain string, qtype uint16) (nodeDNSResolution, bool) {
	var ipText string
	recordType := qtype
	if qtype == dns.TypeA {
		ipText = node.Ipv4
	} else if qtype == dns.TypeAAAA {
		ipText = node.Ipv6
	} else {
		return nodeDNSResolution{}, false
	}

	if ip := net.ParseIP(ipText); ip != nil {
		return nodeDNSResolution{recordType: recordType, ip: ip}, true
	}

	if node.Cname != "" {
		return nodeDNSResolution{recordType: dns.TypeCNAME, cname: dns.Fqdn(node.Cname)}, true
	}

	baseDomain = strings.TrimRight(baseDomain, ".")
	if baseDomain != "" {
		target := fmt.Sprintf("%s.%s.%s.%s", node.Name, nodeGroupName, locationName, baseDomain)
		return nodeDNSResolution{recordType: dns.TypeCNAME, cname: dns.Fqdn(target)}, true
	}

	return nodeDNSResolution{}, false
}

func (e EdgeCDNX) BuildNodeReponse(node infrastructurev1alpha1.NodeSpec, locationName string, nodeGroupName string, baseDomain string, ttl uint32, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	state := request.Request{W: w, Req: r}

	m := new(dns.Msg)
	m.SetReply(r)
	m.Authoritative = true

	if len(state.Req.Question) > 0 {
		resolution, ok := resolveNodeDNSResolution(node, locationName, nodeGroupName, baseDomain, state.Req.Question[0].Qtype)
		if ok {
			switch resolution.recordType {
			case dns.TypeA:
				m.Answer = append(m.Answer, &dns.A{
					Hdr: dns.RR_Header{Name: state.Name(), Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: ttl},
					A:   resolution.ip,
				})
			case dns.TypeAAAA:
				m.Answer = append(m.Answer, &dns.AAAA{
					Hdr:  dns.RR_Header{Name: state.Name(), Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: ttl},
					AAAA: resolution.ip,
				})
			case dns.TypeCNAME:
				m.Answer = append(m.Answer, &dns.CNAME{
					Hdr:    dns.RR_Header{Name: state.Name(), Rrtype: dns.TypeCNAME, Class: dns.ClassINET, Ttl: ttl},
					Target: resolution.cname,
				})
			}
		}
	}

	state.SizeAndDo(m)
	m = state.Scrub(m)
	err := w.WriteMsg(m)

	if err != nil {
		log.Error(fmt.Sprintf("edgecdnx: DNS response write failure %v", err))
		return dns.RcodeServerFailure, err
	}
	log.Debug(fmt.Sprintf("edgecdnx: DNS response %s %v", state.Name(), m.Answer))
	return dns.RcodeSuccess, nil
}

func (e EdgeCDNX) BuildSimpleResponse(dnsEndpoint infrastructurev1alpha1.DNSEndpoint, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	state := request.Request{W: w, Req: r}
	m := new(dns.Msg)
	m.SetReply(r)
	m.Authoritative = true

	for _, target := range dnsEndpoint.Spec.Targets {
		record, err := dns.NewRR(fmt.Sprintf("%s %d IN %s %s", state.Name(), dnsEndpoint.Spec.RecordTTL, dnsEndpoint.Spec.RecordType, target))
		if err != nil {
			log.Errorf("edgecdnx: invalid target %q for DNSEndpoint %s/%s: %v", target, dnsEndpoint.Namespace, dnsEndpoint.Name, err)
			return dns.RcodeServerFailure, err
		}
		m.Answer = append(m.Answer, record)
	}

	state.SizeAndDo(m)
	m = state.Scrub(m)
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}

	return dns.RcodeSuccess, nil
}

func (e EdgeCDNX) ServeDNS(ctx context.Context, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	writer := &dnsResponseCapture{ResponseWriter: w}
	rcode, err := e.serveDNS(ctx, writer, r)
	if err != nil || writer.msg == nil {
		return rcode, err
	}
	m := writer.msg
	state := request.Request{W: w, Req: r}
	qtype := state.QType()
	name := state.Name()
	visited := map[string]bool{name: true}
	followed := false
resolve:
	for qtype != dns.TypeCNAME && qtype != dns.TypeANY && m.Rcode == dns.RcodeSuccess {
		var target string
		for _, rr := range m.Answer {
			if cname, ok := rr.(*dns.CNAME); ok && strings.EqualFold(cname.Hdr.Name, name) {
				target = dns.Fqdn(strings.ToLower(cname.Target))
				break
			}
		}
		if target == "" {
			break
		}
		if visited[target] || len(visited) >= 16 {
			return dns.RcodeServerFailure, fmt.Errorf("edgecdnx: CNAME loop or chain limit exceeded at %s", target)
		}
		visited[target] = true
		for _, rr := range m.Answer {
			if strings.EqualFold(rr.Header().Name, target) && (rr.Header().Rrtype == qtype || rr.Header().Rrtype == dns.TypeCNAME) {
				name = target
				continue resolve
			}
		}

		// Follow local data only; recursive resolvers handle external targets.
		endpoint, endpointErr := e.DNSEndpointManager.getDNSEndpoint(target, qtype)
		var zone *zoneEntry
		var conflict bool
		if e.ZoneManager != nil {
			zone, conflict = e.ZoneManager.snapshot.Load().lookup(target)
		}
		if endpoint == nil && !errors.Is(endpointErr, errConflictingDNS) && zone == nil && !conflict {
			break
		}
		query := r.Copy()
		query.Question[0].Name = target
		writer.msg = nil
		rcode, err = e.serveDNS(ctx, writer, query)
		if err != nil || writer.msg == nil {
			return rcode, err
		}
		answer := writer.msg
		m.Answer = append(m.Answer, answer.Answer...)
		m.Ns = answer.Ns
		m.Extra = answer.Extra
		m.Rcode = answer.Rcode
		m.Truncated = m.Truncated || answer.Truncated
		name = target
		followed = true
	}
	if followed {
		state.SizeAndDo(m)
		m = state.Scrub(m)
	}
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}
	return rcode, nil
}

type dnsResponseCapture struct {
	dns.ResponseWriter
	msg *dns.Msg
}

func (w *dnsResponseCapture) WriteMsg(m *dns.Msg) error {
	w.msg = m
	return nil
}

func (e EdgeCDNX) serveDNS(ctx context.Context, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	state := request.Request{W: w, Req: r}
	qname := state.Name()
	var zones *zoneSnapshot
	var zone *zoneEntry
	if e.ZoneManager != nil {
		zones = e.ZoneManager.snapshot.Load()
		var conflict bool
		zone, conflict = zones.lookup(qname)
		if conflict {
			return dns.RcodeServerFailure, fmt.Errorf("%w for zone containing %s", errConflictingDNS, qname)
		}
	}
	handled, rcode, err := e.serveDelegation(state, zones, zone)
	if handled {
		return rcode, err
	}

	// Fetch DNS Endpoint first
	dnsEndpoint, dnsEndpointErr := e.DNSEndpointManager.getDNSEndpoint(qname, state.QType())
	if errors.Is(dnsEndpointErr, errConflictingDNS) {
		return dns.RcodeServerFailure, dnsEndpointErr
	}

	// Main Routing Component
	if dnsEndpointErr == nil {
		scope := scopeFor(dnsEndpoint.Namespace, dnsEndpoint.Spec.Project)
		targetLocation := ""
		switch strings.ToLower(dnsEndpoint.Spec.RoutingPolicy) {

		case "simple":
			// Simple routing returns as is. No fallbacks
			return e.BuildSimpleResponse(*dnsEndpoint.DNSEndpoint, w, r)
		case "roundrobin":
			locations := dnsEndpoint.matchingLocationTargets(e.LocationManager)
			if len(locations) == 0 {
				log.Debugf("edgecdnx: No matching locations found for roundrobin routing of DNSEndpoint %s/%s", dnsEndpoint.Namespace, dnsEndpoint.Name)
				return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
			}
			targetIdx := dnsEndpoint.getNext(len(locations))
			targetLocation = locations[targetIdx].Name
		case "weighted":
			locations := dnsEndpoint.matchingLocationTargets(e.LocationManager)
			if len(locations) == 0 {
				log.Debugf("edgecdnx: No matching locations found for weighted routing of DNSEndpoint %s/%s", dnsEndpoint.Namespace, dnsEndpoint.Name)
				return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
			}
			targetIdx := dnsEndpoint.getWeightedNext(locations)
			targetLocation = locations[targetIdx].Name
		case "failover":
			// Selects Primary target. Primary target fails over to the next if unavailable
			if len(dnsEndpoint.Spec.Targets) == 0 {
				log.Debugf("edgecdnx: No primary target specified for failover routing of DNSEndpoint %s/%s", dnsEndpoint.Namespace, dnsEndpoint.Name)
				return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
			}
			targetLocation = dnsEndpoint.Spec.Targets[0]
		case "geolocation":
			// Geolocation for checks available Prefix routed endpoints
			prefixRouted, matchedLocation := e.PrefixListRoutingManager.IsPrefixRouted(state, dnsEndpoint.Spec.RouteSelector, scope)

			if !prefixRouted {
				geoLookupLocation, geoLookupErr := dnsEndpoint.matchingGeoCandidates(e.LocationManager).lookup(ctx)
				if geoLookupErr != nil {
					log.Errorf("edgecdnx: GeoLookup failed for DNSEndpoint %s/%s: %v", dnsEndpoint.Namespace, dnsEndpoint.Name, geoLookupErr)
					return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
				}
				targetLocation = geoLookupLocation
			} else {
				targetLocation = matchedLocation
			}
		default:
			log.Warningf("edgecdnx: unsupported routing policy %q for DNSEndpoint %s/%s", dnsEndpoint.Spec.RoutingPolicy, dnsEndpoint.Namespace, dnsEndpoint.Name)
			return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
		}

		location, err := e.LocationManager.GetLocationByName(targetLocation, scope)
		if err != nil {
			log.Error(fmt.Sprintf("edgecdnx: Location not found - %v", err))
			return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
		}

		log.Debug(fmt.Sprintf("edgecdnx: Routing to location: %s/%s\n", location.Namespace, location.Name))

		// Filter filters on additional node labels if routeSelector is present
		filter := HashFilters{
			Qtype:         state.Req.Question[0].Qtype,
			RouteSelector: dnsEndpoint.Spec.RouteSelector,
			EndpointName:  dnsEndpoint.Name,
		}

		node, err := e.LocationManager.ApplyHash(&location, state.Name(), filter)
		if err != nil {
			log.Debug(fmt.Sprintf("edgecdnx: Hashing error for DNSEndpoint %s/%s - %v", dnsEndpoint.Namespace, dnsEndpoint.Name, err))

			if location.Spec.Parent != "" {
				// If a parent location is specified, attempt to route to the parent location
				parentLocation, err := e.LocationManager.getLocationInScope(location.Spec.Parent, scopeFor(location.Namespace, location.Spec.Project))
				log.Debug(fmt.Sprintf("edgecdnx: Falling back to parent location %s", location.Spec.Parent))
				if err != nil {
					log.Error(fmt.Sprintf("edgecdnx: Fallback location %s not found", location.Spec.Parent))
					return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
				}
				if !e.LocationManager.MatchesNodeGroupLabels(resourceKey(parentLocation.Namespace, parentLocation.Name), dnsEndpoint.Spec.RouteSelector) {
					log.Debugf("edgecdnx: Parent location %s does not match routeSelector for DNSEndpoint %s/%s", parentLocation.Name, dnsEndpoint.Namespace, dnsEndpoint.Name)
					return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
				}

				node, err := e.LocationManager.ApplyHash(&parentLocation, state.Name(), filter)
				if err == nil {
					log.Debug(fmt.Sprintf("edgecdnx: Fallback to location %s successful", node.LocationName))
					return e.BuildNodeReponse(node.Node, node.LocationName, node.NodeGroupName, location.Spec.BaseDomain, endpointTTL(*dnsEndpoint.DNSEndpoint, e.LocationManager.Config.RecordTTL), w, r)
				}
				log.Debug(fmt.Sprintf("edgecdnx: Fallback to location %s failed - %v", parentLocation.Name, err))

				// Continue down the fallback chain with the parent location as the new location
				location = parentLocation
			}

			for _, fbLoc := range location.Spec.FallbackLocations {
				fallBackLocation, err := e.LocationManager.getLocationInScope(fbLoc, scopeFor(location.Namespace, location.Spec.Project))
				log.Debug(fmt.Sprintf("edgecdnx: Falling back to location %s", fbLoc))
				if err != nil {
					log.Error(fmt.Sprintf("edgecdnx: Fallback location %s not found", fbLoc))
					continue
				}
				if !e.LocationManager.MatchesNodeGroupLabels(resourceKey(fallBackLocation.Namespace, fallBackLocation.Name), dnsEndpoint.Spec.RouteSelector) {
					log.Debugf("edgecdnx: Fallback location %s does not match routeSelector for DNSEndpoint %s/%s", fbLoc, dnsEndpoint.Namespace, dnsEndpoint.Name)
					continue
				}
				node, err := e.LocationManager.ApplyHash(&fallBackLocation, state.Name(), filter)
				if err == nil {
					log.Debug(fmt.Sprintf("edgecdnx: Fallback to location %s successful", node.LocationName))
					return e.BuildNodeReponse(node.Node, node.LocationName, node.NodeGroupName, fallBackLocation.Spec.BaseDomain, endpointTTL(*dnsEndpoint.DNSEndpoint, e.LocationManager.Config.RecordTTL), w, r)
				}
				log.Debug(fmt.Sprintf("edgecdnx: Fallback to location %s failed - %v", fbLoc, err))
			}

			log.Info(fmt.Sprintf("edgecdnx: No nodes found for request %s - %v", state.Name(), err))
			return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
		}

		return e.BuildNodeReponse(node.Node, node.LocationName, node.NodeGroupName, location.Spec.BaseDomain, endpointTTL(*dnsEndpoint.DNSEndpoint, e.LocationManager.Config.RecordTTL), w, r)
	}

	// Local Zone Handling
	if zone == nil {
		return plugin.NextOrFailure(e.Name(), e.Next, ctx, w, r)
	} else {
		m := new(dns.Msg)
		m.SetReply(r)
		m.Authoritative = true

		nxdomain := true
		var soa dns.RR
		for _, r := range zone.records {
			// Handle SOA records
			if r.Header().Rrtype == dns.TypeSOA && soa == nil {
				soa = r
			}
			if r.Header().Name == qname {
				nxdomain = false
				if r.Header().Rrtype == state.QType() || r.Header().Rrtype == dns.TypeCNAME {
					m.Answer = append(m.Answer, r)
				}
			}
		}

		// handle NXDOMAIN, NODATA and normal response here.
		if nxdomain {
			if snapshot := e.DNSEndpointManager.endpoints.Load(); snapshot != nil {
				nxdomain = !snapshot.names[qname]
			}
		}
		if nxdomain {
			m.Rcode = dns.RcodeNameError
			if soa != nil {
				m.Ns = []dns.RR{soa}
			}
			w.WriteMsg(m)
			return dns.RcodeSuccess, nil
		}

		if len(m.Answer) == 0 {
			if soa != nil {
				m.Ns = []dns.RR{soa}
			}
		}

		w.WriteMsg(m)
		return dns.RcodeSuccess, nil
	}
}

func endpointTTL(dnsEndpoint infrastructurev1alpha1.DNSEndpoint, fallback uint32) uint32 {
	if dnsEndpoint.Spec.RecordTTL <= 0 {
		return fallback
	}
	return uint32(dnsEndpoint.Spec.RecordTTL)
}

// Name implements the Handler interface.
func (e EdgeCDNX) Name() string { return "edgecdnx" }

// ResponsePrinter wrap a dns.ResponseWriter and will write example to standard output when WriteMsg is called.
type ResponsePrinter struct {
	dns.ResponseWriter
}

// NewResponsePrinter returns ResponseWriter.
func NewResponsePrinter(w dns.ResponseWriter) *ResponsePrinter {
	return &ResponsePrinter{ResponseWriter: w}
}

// WriteMsg calls the underlying ResponseWriter's WriteMsg method and prints "example" to standard output.
func (r *ResponsePrinter) WriteMsg(res *dns.Msg) error {
	return r.ResponseWriter.WriteMsg(res)
}
