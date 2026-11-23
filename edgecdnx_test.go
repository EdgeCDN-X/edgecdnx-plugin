package edgecdnxplugin

import (
	"context"
	"net"
	"testing"

	infrastructurev1alpha1 "github.com/EdgeCDN-X/edgecdnx-controller/api/v1alpha1"
	coreplugin "github.com/coredns/coredns/plugin"
	"github.com/miekg/dns"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type captureResponseWriter struct {
	testResponseWriter
	msg *dns.Msg
}

func (w *captureResponseWriter) WriteMsg(msg *dns.Msg) error {
	w.msg = msg.Copy()
	return nil
}

func TestServeDNSCNAME(t *testing.T) {
	tests := []struct {
		name        string
		qtype       uint16
		target      string
		targetType  string
		targetValue string
		wantTypes   []uint16
		wantRcode   int
	}{
		{name: "A external target", qtype: dns.TypeA, target: "target.example.net.", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "AAAA external target", qtype: dns.TypeAAAA, target: "target.example.net.", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "TXT external target", qtype: dns.TypeTXT, target: "target.example.net.", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "explicit CNAME", qtype: dns.TypeCNAME, target: "target.example.net.", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "A with local address", qtype: dns.TypeA, target: "target.example.com.", targetType: "A", targetValue: "192.0.2.10", wantTypes: []uint16{dns.TypeCNAME, dns.TypeA}},
		{name: "AAAA with local address", qtype: dns.TypeAAAA, target: "target.example.com.", targetType: "AAAA", targetValue: "2001:db8::10", wantTypes: []uint16{dns.TypeCNAME, dns.TypeAAAA}},
		{name: "AAAA with only local A", qtype: dns.TypeAAAA, target: "target.example.com.", targetType: "A", targetValue: "192.0.2.10", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "CNAME does not follow local address", qtype: dns.TypeCNAME, target: "target.example.com.", targetType: "A", targetValue: "192.0.2.10", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "ANY does not follow local address", qtype: dns.TypeANY, target: "target.example.com.", targetType: "A", targetValue: "192.0.2.10", wantTypes: []uint16{dns.TypeCNAME}},
		{name: "A missing local target", qtype: dns.TypeA, target: "missing.example.com.", wantTypes: []uint16{dns.TypeCNAME}, wantRcode: dns.RcodeNameError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			alias := delegationEndpoint("alias.example.com", "CNAME", tt.target)
			endpoints := []infrastructurev1alpha1.DNSEndpoint{alias}
			if tt.targetType != "" {
				endpoints = append(endpoints, delegationEndpoint(tt.target, tt.targetType, tt.targetValue))
			}
			plugin := EdgeCDNX{
				DNSEndpointManager: newTestDNSEndpointManager(endpoints...),
				ZoneManager:        delegationZoneManager(t, "example.com."),
			}
			query := new(dns.Msg)
			query.SetQuestion("alias.example.com.", tt.qtype)
			query.SetEdns0(1232, true)
			writer := newCaptureResponseWriter()
			rcode, err := plugin.ServeDNS(context.Background(), writer, query)
			if err != nil || rcode != dns.RcodeSuccess || writer.msg == nil {
				t.Fatalf("ServeDNS() = (%d, %v), response = %v", rcode, err, writer.msg)
			}
			msg := writer.msg
			if msg.Rcode != tt.wantRcode || !msg.Authoritative {
				t.Fatalf("response Rcode = %d, AA = %v, want %d, true", msg.Rcode, msg.Authoritative, tt.wantRcode)
			}
			if msg.Question[0] != query.Question[0] {
				t.Fatalf("question changed: %v", msg.Question)
			}
			if len(msg.Answer) != len(tt.wantTypes) {
				t.Fatalf("Answer = %v, want types %v", msg.Answer, tt.wantTypes)
			}
			for i, typ := range tt.wantTypes {
				if msg.Answer[i].Header().Rrtype != typ || msg.Answer[i].Header().Ttl != 300 {
					t.Errorf("Answer[%d] = %v, want type %d and TTL 300", i, msg.Answer[i], typ)
				}
			}
			cname, ok := msg.Answer[0].(*dns.CNAME)
			if !ok || cname.Target != tt.target || cname.Hdr.Name != "alias.example.com." {
				t.Fatalf("CNAME = %v, want alias.example.com. -> %s", msg.Answer[0], tt.target)
			}
			if len(msg.Answer) == 2 && msg.Answer[1].Header().Name != tt.target {
				t.Errorf("target answer owner = %q, want %q", msg.Answer[1].Header().Name, tt.target)
			}
			if len(msg.Answer) == 2 {
				var address net.IP
				switch rr := msg.Answer[1].(type) {
				case *dns.A:
					address = rr.A
				case *dns.AAAA:
					address = rr.AAAA
				}
				if !address.Equal(net.ParseIP(tt.targetValue)) {
					t.Errorf("target address = %v, want %s", address, tt.targetValue)
				}
			}
			if opt := msg.IsEdns0(); opt == nil || opt.UDPSize() != 1232 || !opt.Do() {
				t.Errorf("EDNS was not preserved: %v", opt)
			}
			if tt.wantRcode == dns.RcodeNameError || tt.name == "AAAA with only local A" {
				if len(msg.Ns) != 1 || msg.Ns[0].Header().Rrtype != dns.TypeSOA {
					t.Errorf("negative answer lacks SOA: %v", msg.Ns)
				}
			}
		})
	}
}

func TestServeDNSPreservesCompletedCNAMEAnswerFromNextPlugin(t *testing.T) {
	next := coreplugin.HandlerFunc(func(_ context.Context, w dns.ResponseWriter, r *dns.Msg) (int, error) {
		m := new(dns.Msg)
		m.SetReply(r)
		for _, text := range []string{
			"alias.example.net. 60 IN CNAME target.example.com.",
			"target.example.com. 60 IN A 192.0.2.10",
		} {
			rr, err := dns.NewRR(text)
			if err != nil {
				t.Fatal(err)
			}
			m.Answer = append(m.Answer, rr)
		}
		return dns.RcodeSuccess, w.WriteMsg(m)
	})
	plugin := EdgeCDNX{
		Next:               next,
		DNSEndpointManager: newTestDNSEndpointManager(delegationEndpoint("target.example.com", "A", "192.0.2.20")),
	}
	msg, rcode, err := delegationQuery(t, plugin, "alias.example.net.", dns.TypeA)
	if err != nil || rcode != dns.RcodeSuccess || msg == nil || len(msg.Answer) != 2 {
		t.Fatalf("ServeDNS() = (%v, %d, %v), want original CNAME and A", msg, rcode, err)
	}
	if address := msg.Answer[1].(*dns.A).A.String(); address != "192.0.2.10" {
		t.Errorf("completed target address changed to %s", address)
	}
}

func TestServeDNSCNAMEChains(t *testing.T) {
	for _, loop := range []bool{false, true} {
		t.Run(map[bool]string{false: "chain", true: "loop"}[loop], func(t *testing.T) {
			target := delegationEndpoint("target.example.com", "A", "192.0.2.10")
			if loop {
				target = delegationEndpoint("target.example.com", "CNAME", "alias.example.com.")
			}
			plugin := EdgeCDNX{
				DNSEndpointManager: newTestDNSEndpointManager(
					delegationEndpoint("alias.example.com", "CNAME", "middle.example.com."),
					delegationEndpoint("middle.example.com", "CNAME", "target.example.com."),
					target,
				),
			}
			msg, rcode, err := delegationQuery(t, plugin, "alias.example.com.", dns.TypeA)
			if loop {
				if rcode != dns.RcodeServerFailure || err == nil || msg != nil {
					t.Fatalf("loop result = (%v, %d, %v), want no response, SERVFAIL, error", msg, rcode, err)
				}
			} else if err != nil || rcode != dns.RcodeSuccess || msg == nil || len(msg.Answer) != 3 {
				t.Fatalf("chain result = (%v, %d, %v), want CNAME, CNAME, A", msg, rcode, err)
			}
		})
	}
}

func TestServeDNSLocalZoneCNAMEAndNegativeAnswers(t *testing.T) {
	plugin := EdgeCDNX{
		DNSEndpointManager: newTestDNSEndpointManager(),
		ZoneManager:        delegationZoneManager(t, "example.com."),
	}
	zone := plugin.ZoneManager.snapshot.Load().zones["example.com."]
	for _, text := range []string{
		"alias.example.com. 300 IN CNAME target.example.com.",
		"target.example.com. 300 IN A 192.0.2.10",
	} {
		rr, err := dns.NewRR(text)
		if err != nil {
			t.Fatal(err)
		}
		zone.records = append(zone.records, rr)
	}
	for _, tt := range []struct {
		name      string
		qtype     uint16
		wantRcode int
		wantCount int
	}{
		{name: "alias.example.com.", qtype: dns.TypeA, wantCount: 2},
		{name: "alias.example.com.", qtype: dns.TypeAAAA, wantCount: 1},
		{name: "alias.example.com.", qtype: dns.TypeCNAME, wantCount: 1},
		{name: "missing.example.com.", qtype: dns.TypeA, wantRcode: dns.RcodeNameError},
		{name: "target.example.com.", qtype: dns.TypeAAAA},
	} {
		t.Run(tt.name+"/"+dns.TypeToString[tt.qtype], func(t *testing.T) {
			msg, rcode, err := delegationQuery(t, plugin, tt.name, tt.qtype)
			if err != nil || rcode != dns.RcodeSuccess || msg == nil {
				t.Fatalf("ServeDNS() = (%v, %d, %v)", msg, rcode, err)
			}
			if msg.Rcode != tt.wantRcode || len(msg.Answer) != tt.wantCount {
				t.Fatalf("response = %v, want Rcode %d and %d answers", msg, tt.wantRcode, tt.wantCount)
			}
			if tt.wantCount == 0 && (len(msg.Ns) != 1 || msg.Ns[0].Header().Rrtype != dns.TypeSOA) {
				t.Errorf("negative answer lacks SOA: %v", msg.Ns)
			}
		})
	}
}

func TestBuildNodeResponseTargetPrecedence(t *testing.T) {
	tests := []struct {
		name       string
		node       infrastructurev1alpha1.NodeSpec
		baseDomain string
		qtype      uint16
		wantType   uint16
		wantValue  string
	}{
		{name: "A prefers IPv4", node: infrastructurev1alpha1.NodeSpec{Name: "node", Ipv4: "192.0.2.10", Cname: "node.example.com"}, baseDomain: "edge.example.com", qtype: dns.TypeA, wantType: dns.TypeA, wantValue: "192.0.2.10"},
		{name: "AAAA prefers IPv6", node: infrastructurev1alpha1.NodeSpec{Name: "node", Ipv6: "2001:db8::10", Cname: "node.example.com"}, baseDomain: "edge.example.com", qtype: dns.TypeAAAA, wantType: dns.TypeAAAA, wantValue: "2001:db8::10"},
		{name: "A falls back to CNAME", node: infrastructurev1alpha1.NodeSpec{Name: "node", Cname: "node.example.com"}, baseDomain: "edge.example.com", qtype: dns.TypeA, wantType: dns.TypeCNAME, wantValue: "node.example.com."},
		{name: "AAAA falls back to CNAME", node: infrastructurev1alpha1.NodeSpec{Name: "node", Cname: "node.example.com."}, baseDomain: "edge.example.com", qtype: dns.TypeAAAA, wantType: dns.TypeCNAME, wantValue: "node.example.com."},
		{name: "A falls back to base domain", node: infrastructurev1alpha1.NodeSpec{Name: "node"}, baseDomain: "edge.example.com.", qtype: dns.TypeA, wantType: dns.TypeCNAME, wantValue: "node.cache.location.edge.example.com."},
		{name: "AAAA falls back to base domain", node: infrastructurev1alpha1.NodeSpec{Name: "node"}, baseDomain: "edge.example.com.", qtype: dns.TypeAAAA, wantType: dns.TypeCNAME, wantValue: "node.cache.location.edge.example.com."},
		{name: "invalid IPv4 falls back to CNAME", node: infrastructurev1alpha1.NodeSpec{Name: "node", Ipv4: "invalid", Cname: "node.example.com"}, baseDomain: "edge.example.com", qtype: dns.TypeA, wantType: dns.TypeCNAME, wantValue: "node.example.com."},
		{name: "no usable A target", node: infrastructurev1alpha1.NodeSpec{Name: "node", Ipv6: "2001:db8::10"}, qtype: dns.TypeA},
		{name: "no usable AAAA target", node: infrastructurev1alpha1.NodeSpec{Name: "node", Ipv4: "192.0.2.10"}, qtype: dns.TypeAAAA},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := new(dns.Msg)
			request.SetQuestion("endpoint.example.", tt.qtype)
			writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
				remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
			}}

			rcode, err := (EdgeCDNX{}).BuildNodeReponse(tt.node, "location", "cache", tt.baseDomain, 60, writer, request)
			if err != nil || rcode != dns.RcodeSuccess {
				t.Fatalf("BuildNodeReponse() = (%d, %v), want (%d, nil)", rcode, err, dns.RcodeSuccess)
			}
			if tt.wantType == 0 {
				if len(writer.msg.Answer) != 0 {
					t.Fatalf("Answer = %v, want none", writer.msg.Answer)
				}
				return
			}
			if len(writer.msg.Answer) != 1 {
				t.Fatalf("len(Answer) = %d, want 1", len(writer.msg.Answer))
			}
			answer := writer.msg.Answer[0]
			if answer.Header().Rrtype != tt.wantType {
				t.Fatalf("Answer type = %d, want %d", answer.Header().Rrtype, tt.wantType)
			}
			switch tt.wantType {
			case dns.TypeA:
				if got := answer.(*dns.A).A.String(); got != tt.wantValue {
					t.Fatalf("A = %q, want %q", got, tt.wantValue)
				}
			case dns.TypeAAAA:
				if got := answer.(*dns.AAAA).AAAA.String(); got != tt.wantValue {
					t.Fatalf("AAAA = %q, want %q", got, tt.wantValue)
				}
			case dns.TypeCNAME:
				if got := answer.(*dns.CNAME).Target; got != tt.wantValue {
					t.Fatalf("CNAME = %q, want %q", got, tt.wantValue)
				}
			}
		})
	}
}

func TestServeDNSSimpleEndpointReturnsTargets(t *testing.T) {
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "example-a"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "example.com",
			RoutingPolicy: "Simple",
			RecordTTL:     120,
			RecordType:    "A",
			Targets:       []string{"192.0.2.1", "192.0.2.2"},
		},
	}
	manager := newTestDNSEndpointManager(dnsEndpoint)
	plugin := EdgeCDNX{DNSEndpointManager: manager}
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}

	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil {
		t.Fatalf("ServeDNS() returned an error: %v", err)
	}
	if rcode != dns.RcodeSuccess {
		t.Fatalf("ServeDNS() rcode = %d, want %d", rcode, dns.RcodeSuccess)
	}
	if writer.msg == nil {
		t.Fatal("ServeDNS() did not write a response")
	}
	if len(writer.msg.Answer) != 2 {
		t.Fatalf("len(Answer) = %d, want 2", len(writer.msg.Answer))
	}
	for i, answer := range writer.msg.Answer {
		if answer.Header().Ttl != 120 {
			t.Errorf("Answer[%d].TTL = %d, want 120", i, answer.Header().Ttl)
		}
		if _, ok := answer.(*dns.A); !ok {
			t.Errorf("Answer[%d] type = %T, want *dns.A", i, answer)
		}
	}
}

func TestServeDNSWildcardEndpointAnswersForQueriedName(t *testing.T) {
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "wildcard-a"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "*.me.example.com",
			RoutingPolicy: "Simple",
			RecordTTL:     60,
			RecordType:    "A",
			Targets:       []string{"192.0.2.1"},
		},
	}
	plugin := EdgeCDNX{DNSEndpointManager: newTestDNSEndpointManager(dnsEndpoint)}
	request := new(dns.Msg)
	request.SetQuestion("api.me.example.com.", dns.TypeA)
	writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}

	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil {
		t.Fatalf("ServeDNS() returned an error: %v", err)
	}
	if rcode != dns.RcodeSuccess {
		t.Fatalf("ServeDNS() rcode = %d, want %d", rcode, dns.RcodeSuccess)
	}
	if len(writer.msg.Answer) != 1 {
		t.Fatalf("len(Answer) = %d, want 1", len(writer.msg.Answer))
	}
	if got, want := writer.msg.Answer[0].Header().Name, "api.me.example.com."; got != want {
		t.Fatalf("Answer owner = %q, want queried name %q", got, want)
	}
}

func TestServeDNSSimpleEndpointReturnsTXTTargets(t *testing.T) {
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "example-txt"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "example.com",
			RoutingPolicy: "Simple",
			RecordTTL:     60,
			RecordType:    "TXT",
			Targets:       []string{`"verification=value"`},
		},
	}
	manager := newTestDNSEndpointManager(dnsEndpoint)
	plugin := EdgeCDNX{DNSEndpointManager: manager}
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeTXT)
	writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}

	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil {
		t.Fatalf("ServeDNS() returned an error: %v", err)
	}
	if rcode != dns.RcodeSuccess {
		t.Fatalf("ServeDNS() rcode = %d, want %d", rcode, dns.RcodeSuccess)
	}
	if len(writer.msg.Answer) != 1 {
		t.Fatalf("len(Answer) = %d, want 1", len(writer.msg.Answer))
	}
	answer, ok := writer.msg.Answer[0].(*dns.TXT)
	if !ok {
		t.Fatalf("Answer[0] type = %T, want *dns.TXT", writer.msg.Answer[0])
	}
	if len(answer.Txt) != 1 || answer.Txt[0] != "verification=value" {
		t.Fatalf("TXT values = %v, want [verification=value]", answer.Txt)
	}
}

func TestServeDNSDuplicateLocationNamesStayWithinTenant(t *testing.T) {
	for _, policy := range []string{"RoundRobin", "Weighted", "Geolocation", "Failover"} {
		t.Run(policy, func(t *testing.T) {
			endpoint := infrastructurev1alpha1.DNSEndpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "endpoint", Namespace: "tenant-a"},
				Spec: infrastructurev1alpha1.DNSEndpointSpec{
					Project: &corev1.LocalObjectReference{Name: "one"}, DNSName: "example.com", RecordType: "A", RoutingPolicy: policy,
					Targets: []string{"edge"},
				},
			}
			locations := newTestLocationManager(t)
			locations.Config.RecordTTL = 60
			for _, tenant := range []struct{ namespace, project, name, ip string }{
				{"tenant-a", "one", "edge", "192.0.2.1"}, {"tenant-b", "one", "edge", "192.0.2.2"}, {"tenant-a", "two", "foreign", "192.0.2.3"},
			} {
				location := newTestLocation(tenant.name, nil, "", "node")
				location.Namespace = tenant.namespace
				location.Spec.Project = &corev1.LocalObjectReference{Name: tenant.project}
				location.Spec.GeoLookup.Attributes = map[string]infrastructurev1alpha1.GeoLookupAttributeSpec{"default": {Weight: 1}}
				location.Spec.NodeGroups[0].Nodes[0].Ipv4 = tenant.ip
				locations.locationEventHandlers().AddFunc(testLocationObject(t, location))
			}
			prefixes := newTestPrefixListRoutingManager()
			plugin := EdgeCDNX{DNSEndpointManager: newTestDNSEndpointManager(endpoint), LocationManager: &locations, PrefixListRoutingManager: &prefixes}
			for range 4 {
				request := new(dns.Msg)
				request.SetQuestion("example.com.", dns.TypeA)
				writer := &captureResponseWriter{testResponseWriter: testResponseWriter{remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353}}}
				rcode, err := plugin.ServeDNS(context.Background(), writer, request)
				if err != nil || rcode != dns.RcodeSuccess || writer.msg == nil || len(writer.msg.Answer) != 1 {
					t.Fatalf("ServeDNS failed: rcode=%d err=%v answer=%v", rcode, err, writer.msg)
				}
				if answer, ok := writer.msg.Answer[0].(*dns.A); !ok || answer.A.String() != "192.0.2.1" {
					t.Fatalf("cross-tenant DNS answer: %v", writer.msg.Answer)
				}
			}
		})
	}
}

func TestServeDNSUsesAuthorizedSharedLocationsForRoutingModes(t *testing.T) {
	for _, policy := range []string{"RoundRobin", "Weighted", "Geolocation", "Failover"} {
		t.Run(policy, func(t *testing.T) {
			endpoint := infrastructurev1alpha1.DNSEndpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "endpoint", Namespace: "tenant-a"},
				Spec: infrastructurev1alpha1.DNSEndpointSpec{
					Project:       &corev1.LocalObjectReference{Name: "frontend"},
					DNSName:       "example.com",
					RecordType:    "A",
					RoutingPolicy: policy,
					Targets:       []string{"edge"},
				},
			}
			location := newTestLocation("edge", map[string]string{"role": "edge"}, "", "shared-node")
			location.Namespace = "tenant-b"
			location.Spec.Project = &corev1.LocalObjectReference{Name: "platform"}
			location.Spec.Sharing = &infrastructurev1alpha1.ResourceSharing{
				Projects: []infrastructurev1alpha1.ProjectReference{{Namespace: "tenant-a", Name: "frontend"}},
			}
			location.Spec.GeoLookup.Attributes = map[string]infrastructurev1alpha1.GeoLookupAttributeSpec{"default": {Weight: 1}}
			location.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.77"
			locations := newTestLocationManager(t)
			locations.locationEventHandlers().AddFunc(testLocationObject(t, location))
			locations.Config.RecordTTL = 60
			prefixes := newTestPrefixListRoutingManager()
			plugin := EdgeCDNX{
				DNSEndpointManager:       newTestDNSEndpointManager(endpoint),
				LocationManager:          &locations,
				PrefixListRoutingManager: &prefixes,
			}

			request := new(dns.Msg)
			request.SetQuestion("example.com.", dns.TypeA)
			writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
				remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
			}}
			rcode, err := plugin.ServeDNS(context.Background(), writer, request)
			if err != nil || rcode != dns.RcodeSuccess || writer.msg == nil || len(writer.msg.Answer) != 1 {
				t.Fatalf("ServeDNS failed: rcode=%d err=%v answer=%v", rcode, err, writer.msg)
			}
			if answer, ok := writer.msg.Answer[0].(*dns.A); !ok || answer.A.String() != "192.0.2.77" {
				t.Fatalf("shared Location was not selected: %v", writer.msg.Answer)
			}
		})
	}
}

func TestServeDNSGeolocationUsesOnlySourceProjectPrefixesAndSharedDestination(t *testing.T) {
	endpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "endpoint", Namespace: "tenant-a"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			Project:       &corev1.LocalObjectReference{Name: "frontend"},
			DNSName:       "example.com",
			RecordType:    "A",
			RoutingPolicy: "Geolocation",
		},
	}
	location := newTestLocation("edge", nil, "", "shared-node")
	location.Namespace = "tenant-b"
	location.Spec.Project = &corev1.LocalObjectReference{Name: "platform"}
	location.Spec.Sharing = &infrastructurev1alpha1.ResourceSharing{AllProjects: true}
	location.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.88"
	locations := newTestLocationManager(t)
	locations.locationEventHandlers().AddFunc(testLocationObject(t, location))

	prefixes := newTestPrefixListRoutingManager()
	sourceScope := routingScope{namespace: "tenant-a", project: "frontend"}
	table := prefixes.routingTableFor(nil, sourceScope)
	_, prefix, err := net.ParseCIDR("198.51.100.0/24")
	if err != nil {
		t.Fatal(err)
	}
	table.RoutingV4.Add(PrefixTreeEntry{Location: "edge", Prefix: *prefix})
	foreignTable := prefixes.routingTableFor(nil, routingScope{namespace: "tenant-b", project: "platform"})
	foreignTable.RoutingV4.Add(PrefixTreeEntry{Location: "private-edge", Prefix: *prefix})

	plugin := EdgeCDNX{
		DNSEndpointManager:       newTestDNSEndpointManager(endpoint),
		LocationManager:          &locations,
		PrefixListRoutingManager: &prefixes,
	}
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}
	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil || rcode != dns.RcodeSuccess || writer.msg == nil || len(writer.msg.Answer) != 1 {
		t.Fatalf("ServeDNS failed: rcode=%d err=%v answer=%v", rcode, err, writer.msg)
	}
	if answer, ok := writer.msg.Answer[0].(*dns.A); !ok || answer.A.String() != "192.0.2.88" {
		t.Fatalf("source prefix did not route to authorized shared Location: %v", writer.msg.Answer)
	}
}

func TestSharedLocationResolvesItsPrivateInfrastructureFallbacks(t *testing.T) {
	for _, mode := range []string{"parent", "fallback"} {
		t.Run(mode, func(t *testing.T) {
			endpoint := infrastructurev1alpha1.DNSEndpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "endpoint", Namespace: "tenant-a"},
				Spec: infrastructurev1alpha1.DNSEndpointSpec{
					Project:       &corev1.LocalObjectReference{Name: "frontend"},
					DNSName:       "example.com",
					RecordType:    "A",
					RoutingPolicy: "Failover",
					Targets:       []string{"edge"},
				},
			}
			shared := newTestLocation("edge", nil, "", "")
			shared.Namespace = "tenant-b"
			shared.Spec.Project = &corev1.LocalObjectReference{Name: "platform"}
			shared.Spec.Sharing = &infrastructurev1alpha1.ResourceSharing{
				Projects: []infrastructurev1alpha1.ProjectReference{{Namespace: "tenant-a", Name: "frontend"}},
			}
			dependencyName := "platform-fallback"
			if mode == "parent" {
				shared.Spec.Parent = "platform-parent"
				dependencyName = "platform-parent"
			} else {
				shared.Spec.FallbackLocations = []string{dependencyName}
			}
			dependency := newTestLocation(dependencyName, nil, "", "dependency-node")
			dependency.Namespace = "tenant-b"
			dependency.Spec.Project = &corev1.LocalObjectReference{Name: "platform"}
			dependency.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.99"
			locations := newTestLocationManager(t)
			handlers := locations.locationEventHandlers()
			handlers.AddFunc(testLocationObject(t, shared))
			handlers.AddFunc(testLocationObject(t, dependency))
			prefixes := newTestPrefixListRoutingManager()

			plugin := EdgeCDNX{
				DNSEndpointManager:       newTestDNSEndpointManager(endpoint),
				LocationManager:          &locations,
				PrefixListRoutingManager: &prefixes,
			}
			request := new(dns.Msg)
			request.SetQuestion("example.com.", dns.TypeA)
			writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
				remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
			}}
			rcode, err := plugin.ServeDNS(context.Background(), writer, request)
			if err != nil || rcode != dns.RcodeSuccess || writer.msg == nil || len(writer.msg.Answer) != 1 {
				t.Fatalf("ServeDNS failed: rcode=%d err=%v answer=%v", rcode, err, writer.msg)
			}
			if answer, ok := writer.msg.Answer[0].(*dns.A); !ok || answer.A.String() != "192.0.2.99" {
				t.Fatalf("private infrastructure fallback was not used: %v", writer.msg.Answer)
			}
		})
	}
}

func TestServeDNSGeolocationEndpointUsesPrefixRoutingAndSelector(t *testing.T) {
	routeSelector := &metav1.LabelSelector{MatchLabels: map[string]string{"tenant": "acme"}}
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "example-a"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "example.com",
			RoutingPolicy: "Geolocation",
			RecordTTL:     45,
			RecordType:    "A",
			RouteSelector: routeSelector,
		},
	}
	dnsEndpointManager := newTestDNSEndpointManager(dnsEndpoint)
	prefixManager := newTestPrefixListRoutingManager()
	addTestPrefixRoute(t, prefixManager, map[string]string{"tenant": "acme"}, "198.51.100.0/24", "edge-location")

	location := newTestLocation("edge-location", nil, "", "edge-node")
	location.Spec.NodeGroups[0].Labels = map[string]string{"tenant": "acme"}
	locationManager := newTestLocationManager(t)
	locationManager.Locations[location.Name] = location
	locationManager.Config.RecordTTL = 60

	plugin := EdgeCDNX{
		DNSEndpointManager:       dnsEndpointManager,
		PrefixListRoutingManager: &prefixManager,
		LocationManager:          &locationManager,
	}
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}

	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil {
		t.Fatalf("ServeDNS() returned an error: %v", err)
	}
	if rcode != dns.RcodeSuccess {
		t.Fatalf("ServeDNS() rcode = %d, want %d", rcode, dns.RcodeSuccess)
	}
	if len(writer.msg.Answer) != 1 {
		t.Fatalf("len(Answer) = %d, want 1", len(writer.msg.Answer))
	}
	answer, ok := writer.msg.Answer[0].(*dns.A)
	if !ok {
		t.Fatalf("Answer[0] type = %T, want *dns.A", writer.msg.Answer[0])
	}
	if got, want := answer.A.String(), "192.0.2.1"; got != want {
		t.Fatalf("A target = %q, want %q", got, want)
	}
	if answer.Hdr.Ttl != 45 {
		t.Fatalf("A TTL = %d, want 45", answer.Hdr.Ttl)
	}
}

func TestServeDNSRoundRobinEndpointCyclesThroughLocations(t *testing.T) {
	routeSelector := &metav1.LabelSelector{MatchLabels: map[string]string{"tenant": "acme"}}
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "example-rr"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "example.com",
			RoutingPolicy: "RoundRobin",
			RecordTTL:     30,
			RecordType:    "A",
			RouteSelector: routeSelector,
		},
	}
	dnsEndpointManager := newTestDNSEndpointManager(dnsEndpoint)

	locA := newTestLocation("loc-a", map[string]string{"tenant": "acme"}, "", "node-a")
	locA.Spec.NodeGroups[0].Labels = map[string]string{"tenant": "acme"}
	locA.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.1"

	locB := newTestLocation("loc-b", map[string]string{"tenant": "acme"}, "", "node-b")
	locB.Spec.NodeGroups[0].Labels = map[string]string{"tenant": "acme"}
	locB.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.2"

	locC := newTestLocation("loc-c", map[string]string{"tenant": "acme"}, "", "node-c")
	locC.Spec.NodeGroups[0].Labels = map[string]string{"tenant": "acme"}
	locC.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.3"

	locationManager := newTestLocationManager(t)
	locationManager.Locations[locA.Name] = locA
	locationManager.Locations[locB.Name] = locB
	locationManager.Locations[locC.Name] = locC
	locationManager.Config.RecordTTL = 60

	plugin := EdgeCDNX{
		DNSEndpointManager: dnsEndpointManager,
		LocationManager:    &locationManager,
	}

	// Sorted locations are [loc-a, loc-b, loc-c]; GetNext starts by incrementing to 1, so
	// the first response lands on loc-b and then wraps every 3 calls.
	wantIPs := []string{"192.0.2.2", "192.0.2.3", "192.0.2.1", "192.0.2.2"}
	for i, want := range wantIPs {
		request := new(dns.Msg)
		request.SetQuestion("example.com.", dns.TypeA)
		writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
			remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
		}}

		rcode, err := plugin.ServeDNS(context.Background(), writer, request)
		if err != nil {
			t.Fatalf("call %d: ServeDNS() returned an error: %v", i, err)
		}
		if rcode != dns.RcodeSuccess {
			t.Fatalf("call %d: ServeDNS() rcode = %d, want %d", i, rcode, dns.RcodeSuccess)
		}
		if len(writer.msg.Answer) != 1 {
			t.Fatalf("call %d: len(Answer) = %d, want 1", i, len(writer.msg.Answer))
		}
		answer, ok := writer.msg.Answer[0].(*dns.A)
		if !ok {
			t.Fatalf("call %d: Answer[0] type = %T, want *dns.A", i, writer.msg.Answer[0])
		}
		if got := answer.A.String(); got != want {
			t.Fatalf("call %d: A target = %q, want %q", i, got, want)
		}
	}
}

func TestServeDNSRoundRobinEndpointFallsThroughWhenNoLocationsMatch(t *testing.T) {
	routeSelector := &metav1.LabelSelector{MatchLabels: map[string]string{"tenant": "acme"}}
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "example-rr"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "example.com",
			RoutingPolicy: "RoundRobin",
			RecordTTL:     30,
			RecordType:    "A",
			RouteSelector: routeSelector,
		},
	}
	dnsEndpointManager := newTestDNSEndpointManager(dnsEndpoint)

	locationManager := newTestLocationManager(t)

	plugin := EdgeCDNX{
		DNSEndpointManager: dnsEndpointManager,
		LocationManager:    &locationManager,
	}
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}

	_, err := plugin.ServeDNS(context.Background(), writer, request)
	if err == nil {
		t.Fatal("expected an error when no locations match the route selector")
	}
}

func TestServeDNSWeightedEndpointUsesEntryState(t *testing.T) {
	manager := newTestDNSEndpointManager(infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "weighted"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName: "example.com", RecordType: "A", RoutingPolicy: "Weighted",
		},
	})
	manager.Sync = nil
	locationManager := newTestLocationManager(t)
	for i, name := range []string{"loc-a", "loc-b"} {
		location := newTestLocation(name, nil, "", "node")
		location.Spec.Weight = int32(i + 1)
		location.Spec.NodeGroups[0].Nodes[0].Ipv4 = []string{"192.0.2.1", "192.0.2.2"}[i]
		locationManager.Locations[name] = location
	}
	plugin := EdgeCDNX{
		DNSEndpointManager: manager,
		LocationManager:    &locationManager,
	}
	for _, want := range []string{"192.0.2.2", "192.0.2.1", "192.0.2.2", "192.0.2.2", "192.0.2.1", "192.0.2.2"} {
		request := new(dns.Msg)
		request.SetQuestion("example.com.", dns.TypeA)
		writer := newCaptureResponseWriter()
		rcode, err := plugin.ServeDNS(context.Background(), writer, request)
		if err != nil || rcode != dns.RcodeSuccess {
			t.Fatalf("ServeDNS() = %d, %v", rcode, err)
		}
		assertFailoverAnswer(t, writer, want)
	}
}

func TestServeDNSFailoverEndpointUsesPrimaryLocation(t *testing.T) {
	plugin, endpointKey := newFailoverTestPlugin(t, false, false)
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := newCaptureResponseWriter()

	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil {
		t.Fatalf("ServeDNS() returned an error: %v", err)
	}
	if rcode != dns.RcodeSuccess {
		t.Fatalf("ServeDNS() rcode = %d, want %d", rcode, dns.RcodeSuccess)
	}
	assertFailoverAnswer(t, writer, "192.0.2.1")
	if endpointKey.name == "" {
		t.Fatal("failover endpoint key must not be empty")
	}
}

func TestServeDNSFailoverEndpointUsesFirstHealthyFallback(t *testing.T) {
	plugin, _ := newFailoverTestPlugin(t, true, false)
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := newCaptureResponseWriter()

	rcode, err := plugin.ServeDNS(context.Background(), writer, request)
	if err != nil {
		t.Fatalf("ServeDNS() returned an error: %v", err)
	}
	if rcode != dns.RcodeSuccess {
		t.Fatalf("ServeDNS() rcode = %d, want %d", rcode, dns.RcodeSuccess)
	}
	assertFailoverAnswer(t, writer, "192.0.2.2")
}

func TestServeDNSFailoverEndpointFailsWhenAllLocationsUnhealthy(t *testing.T) {
	plugin, _ := newFailoverTestPlugin(t, true, true)
	request := new(dns.Msg)
	request.SetQuestion("example.com.", dns.TypeA)
	writer := newCaptureResponseWriter()

	_, err := plugin.ServeDNS(context.Background(), writer, request)
	if err == nil {
		t.Fatal("expected an error when the primary and fallback locations are unhealthy")
	}
	if writer.msg != nil {
		t.Fatal("ServeDNS() wrote a response despite all failover locations being unhealthy")
	}
}

func newFailoverTestPlugin(t *testing.T, primaryUnhealthy, fallbackUnhealthy bool) (EdgeCDNX, endpointKey) {
	t.Helper()
	routeSelector := &metav1.LabelSelector{MatchLabels: map[string]string{"tenant": "acme"}}
	dnsEndpoint := infrastructurev1alpha1.DNSEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: "example-failover"},
		Spec: infrastructurev1alpha1.DNSEndpointSpec{
			DNSName:       "example.com",
			RoutingPolicy: "Failover",
			RecordTTL:     30,
			RecordType:    "A",
			Targets:       []string{"primary"},
			RouteSelector: routeSelector,
		},
	}
	key := dnsEndpointKey(dnsEndpoint.Spec.DNSName, dnsEndpoint.Spec.RecordType)
	dnsEndpointManager := newTestDNSEndpointManager(dnsEndpoint)

	primary := newTestLocation("primary", map[string]string{"tenant": "acme"}, "", "primary-node")
	primary.Spec.FallbackLocations = []string{"backup"}
	backup := newTestLocation("backup", map[string]string{"tenant": "acme"}, "", "backup-node")
	backup.Spec.NodeGroups[0].Nodes[0].Ipv4 = "192.0.2.2"
	if primaryUnhealthy {
		setTestNodeHealth(&primary, false)
	}
	if fallbackUnhealthy {
		setTestNodeHealth(&backup, false)
	}

	locationManager := newTestLocationManager(t)
	locationManager.Locations[primary.Name] = primary
	locationManager.Locations[backup.Name] = backup
	locationManager.Config.RecordTTL = 60

	return EdgeCDNX{
		DNSEndpointManager: dnsEndpointManager,
		LocationManager:    &locationManager,
	}, key
}

func setTestNodeHealth(location *infrastructurev1alpha1.Location, healthy bool) {
	nodeName := location.Spec.NodeGroups[0].Nodes[0].Name
	location.Status.NodeStatus = map[string]infrastructurev1alpha1.NodeInstanceStatus{
		nodeName: {
			Conditions: []infrastructurev1alpha1.NodeCondition{{
				Type:   infrastructurev1alpha1.HealthCheckSuccessful,
				Stack:  infrastructurev1alpha1.StackTypeIPv4,
				Status: healthy,
			}},
		},
	}
}

func newCaptureResponseWriter() *captureResponseWriter {
	return &captureResponseWriter{testResponseWriter: testResponseWriter{
		remoteAddr: &net.UDPAddr{IP: net.ParseIP("198.51.100.10"), Port: 5353},
	}}
}

func assertFailoverAnswer(t *testing.T, writer *captureResponseWriter, want string) {
	t.Helper()
	if writer.msg == nil {
		t.Fatal("ServeDNS() did not write a response")
	}
	if len(writer.msg.Answer) != 1 {
		t.Fatalf("len(Answer) = %d, want 1", len(writer.msg.Answer))
	}
	answer, ok := writer.msg.Answer[0].(*dns.A)
	if !ok {
		t.Fatalf("Answer[0] type = %T, want *dns.A", writer.msg.Answer[0])
	}
	if got := answer.A.String(); got != want {
		t.Fatalf("A target = %q, want %q", got, want)
	}
}
