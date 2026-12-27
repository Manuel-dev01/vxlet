package guest

import (
	"context"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/Manuel-dev01/vxlet/agent/nft"
	agentv1 "github.com/Manuel-dev01/vxlet/api/agent/v1"
)

const nftTime = 4 * time.Second

// services is the Service table in force. Its lock is apart from the Server's, so that a slow nft holds
// up no hook and no probe. The Server's may be taken while this one is held, and never the other way
// round.
type services struct {
	mu sync.Mutex
	// table is nil until one is applied, and when what the kernel has is not known.
	table *agentv1.ServiceTable
	// version is table's, to be read without the lock.
	version atomic.Uint64
	// tried says that it was found out whether the machine can be the entry of Services, and entries that it can. The
	// second is to be read without the lock too.
	tried   bool
	entries atomic.Bool
}

// passOn readies the machine to be the entry of Services, once. When it cannot be one, the controller chooses another.
func (s *Server) passOn(ctx context.Context) {
	if s.services.tried {
		return
	}
	s.services.tried = true
	ctx, cancel := context.WithTimeout(ctx, nftTime)
	defer cancel()
	if err := s.system.PassOn(ctx); err != nil {
		s.warn("connections from outside to Services cannot come in through this pod", err)
		return
	}
	s.services.entries.Store(true)
}

func (v *services) set(table *agentv1.ServiceTable) {
	v.table = table
	v.version.Store(table.GetVersion())
}

// ApplyServices puts a newer Service table in force.
func (s *Server) ApplyServices(ctx context.Context, table *agentv1.ServiceTable) (*agentv1.Applied, error) {
	began := time.Now()
	s.mu.Lock()
	err := s.allowed(table.GetToken())
	config := s.config
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	cidr, err := netip.ParsePrefix(config.Cluster.ServiceCIDR)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, "the pod's configuration has no Service range")
	}

	s.services.mu.Lock()
	defer s.services.mu.Unlock()
	old := s.services.table
	if old != nil && table.GetVersion() <= old.GetVersion() {
		return &agentv1.Applied{Version: old.GetVersion()}, nil
	}
	// The token is not kept: what is on file is for this agent alone, and it does not need it.
	table = proto.CloneOf(table)
	table.Token = ""
	if s.passOn(ctx); !s.services.entries.Load() {
		table = nft.WithoutEntries(table)
	}
	if err := s.enforce(ctx, old, table, cidr); err != nil {
		if errors.Is(err, nft.ErrRefused) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		s.log.Error("the Service table was not applied", "version", table.GetVersion(), "error", err)
		return nil, status.Errorf(codes.Internal, "the Service table was not applied: %v", err)
	}
	s.keepTable(table)
	s.mu.Lock()
	s.served = true
	s.settle()
	s.mu.Unlock()

	// The old endpoints of UDP Services, such as a DNS server that is gone, would be used for ever.
	if stale, err := nft.StaleUDP(old, table, cidr); err == nil && len(stale) > 0 {
		gone := make(map[nft.StaleFlow]bool, len(stale))
		for _, flow := range stale {
			gone[flow] = true
		}
		_, err := s.system.ForgetFlows(func(flow Flow) bool {
			return flow.Protocol == 17 && (gone[nft.StaleFlow{Service: flow.To, Endpoint: flow.Answers}] ||
				gone[nft.StaleFlow{Entry: flow.To.Port(), Endpoint: flow.Answers}])
		})
		if err != nil {
			s.log.Warn("flows to endpoints that are gone may live on", "error", err)
		}
	}
	return &agentv1.Applied{Version: table.GetVersion(), Rules: endpoints(table), TookUs: uint64(time.Since(began).Microseconds())}, nil
}

// enforce changes the kernel's rules from old to table, and replaces them all when old is nil or is not
// what the kernel has, as when the workload changed them.
func (s *Server) enforce(ctx context.Context, old, table *agentv1.ServiceTable, cidr netip.Prefix) error {
	ctx, cancel := context.WithTimeout(ctx, nftTime)
	defer cancel()
	if old != nil {
		script, err := nft.Update(old, table, cidr)
		if err != nil {
			return err
		}
		if strings.TrimSpace(script) == "" {
			s.services.set(table)
			return nil
		}
		if err = s.system.NFT(ctx, script); err == nil {
			s.services.set(table)
			return nil
		}
		s.log.Warn("the Service rules could not be changed in place, so they are replaced", "error", err)
	}
	script, err := nft.Render(table, cidr)
	if err != nil {
		return err
	}
	// A script that was cut short may have been applied or not.
	s.services.set(nil)
	if err := s.system.NFT(ctx, script); err != nil {
		return err
	}
	s.services.set(table)
	return nil
}

func endpoints(table *agentv1.ServiceTable) (n uint32) {
	for _, service := range table.GetServices() {
		for _, port := range service.GetPorts() {
			n += uint32(len(port.GetEndpoints()))
		}
	}
	return n
}

// keepTable puts a table on file, with the boot whose kernel has it in front, on a line of
// its own.
func (s *Server) keepTable(table *agentv1.ServiceTable) {
	body, err := proto.Marshal(table)
	if err == nil {
		err = put(s.path(tableFile), append([]byte(s.system.BootID()+"\n"), body...), 0o600)
	}
	if err != nil {
		s.log.Warn("the Service table could not be kept for the next agent", "error", err)
	}
}

// takeUpServices puts the table of the agent before in force again, whole: that agent may have ended
// between the kernel's change and the file's. It says whether a table is in force.
func (s *Server) takeUpServices(ctx context.Context, config *agentv1.Config) bool {
	s.services.mu.Lock()
	defer s.services.mu.Unlock()
	s.passOn(ctx) // here already, so that Status can say it before the first table
	if s.services.table != nil {
		return true
	}
	text, err := os.ReadFile(s.path(tableFile))
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			s.log.Warn("the Service table on file could not be read", "error", err)
		}
		return false
	}
	boot, body, _ := strings.Cut(string(text), "\n")
	table := &agentv1.ServiceTable{}
	if boot != s.system.BootID() || proto.Unmarshal([]byte(body), table) != nil {
		return false
	}
	cidr, err := netip.ParsePrefix(config.Cluster.ServiceCIDR)
	if err != nil {
		return false
	}
	if !s.services.entries.Load() {
		table = nft.WithoutEntries(table)
	}
	if err := s.enforce(ctx, nil, table, cidr); err != nil {
		s.log.Warn("the Service table on file could not be applied", "error", err)
		return false
	}
	return true
}
