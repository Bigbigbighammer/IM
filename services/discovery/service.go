package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/aaron/im/pkg/repository"
	"github.com/aaron/im/proto/discovery"
	"github.com/aaron/im/proto/gateway"
)

// ---------------------------------------------------------------------------
// ServiceRegistry — in-memory service instance registry
// ---------------------------------------------------------------------------

// ServiceRegistry maintains a map of service_name -> service_id -> addr.
type ServiceRegistry struct {
	mu       sync.RWMutex
	services map[string]map[string]string // serviceName -> serviceID -> addr
}

func NewServiceRegistry() *ServiceRegistry {
	return &ServiceRegistry{
		services: make(map[string]map[string]string),
	}
}

func (r *ServiceRegistry) RegisterService(serviceName, serviceID, addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.services[serviceName] == nil {
		r.services[serviceName] = make(map[string]string)
	}
	r.services[serviceName][serviceID] = addr
}

func (r *ServiceRegistry) DeregisterService(serviceName, serviceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if instances, ok := r.services[serviceName]; ok {
		delete(instances, serviceID)
		if len(instances) == 0 {
			delete(r.services, serviceName)
		}
	}
}

func (r *ServiceRegistry) Discover(serviceName string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	instances, ok := r.services[serviceName]
	if !ok {
		return nil
	}
	addrs := make([]string, 0, len(instances))
	for _, addr := range instances {
		addrs = append(addrs, addr)
	}
	return addrs
}

// ---------------------------------------------------------------------------
// DiscoveryService — implements discovery.DiscoveryServiceServer
// ---------------------------------------------------------------------------

// DiscoveryService implements the gRPC DiscoveryServiceServer interface.
// It delegates user-route operations to a RouteRepository and pushes
// notifications to Gateways via gRPC.
type DiscoveryService struct {
	discovery.UnimplementedDiscoveryServiceServer

	routeRepo    repository.RouteRepository
	registry     *ServiceRegistry
	notifyClient gateway.NotifyServiceClient
}

func NewDiscoveryService(routeRepo repository.RouteRepository, registry *ServiceRegistry, notifyClient gateway.NotifyServiceClient) *DiscoveryService {
	return &DiscoveryService{
		routeRepo:    routeRepo,
		registry:     registry,
		notifyClient: notifyClient,
	}
}

// --- Service registry gRPC methods -----------------------------------------

func (s *DiscoveryService) RegisterService(ctx context.Context, req *discovery.RegisterServiceRequest) (*discovery.RegisterServiceResponse, error) {
	if req.ServiceName == "" || req.ServiceId == "" || req.Addr == "" {
		return nil, fmt.Errorf("service_name, service_id and addr are required")
	}
	s.registry.RegisterService(req.ServiceName, req.ServiceId, req.Addr)
	return &discovery.RegisterServiceResponse{}, nil
}

func (s *DiscoveryService) DeregisterService(ctx context.Context, req *discovery.DeregisterServiceRequest) (*discovery.DeregisterServiceResponse, error) {
	if req.ServiceName == "" || req.ServiceId == "" {
		return nil, fmt.Errorf("service_name and service_id are required")
	}
	s.registry.DeregisterService(req.ServiceName, req.ServiceId)
	return &discovery.DeregisterServiceResponse{}, nil
}

func (s *DiscoveryService) Discover(ctx context.Context, req *discovery.DiscoverRequest) (*discovery.DiscoverResponse, error) {
	if req.ServiceName == "" {
		return nil, fmt.Errorf("service_name is required")
	}
	addrs := s.registry.Discover(req.ServiceName)
	if addrs == nil {
		addrs = []string{}
	}
	return &discovery.DiscoverResponse{Addrs: addrs}, nil
}

// --- User route gRPC methods -----------------------------------------------

func (s *DiscoveryService) RegisterRoute(ctx context.Context, req *discovery.RegisterRouteRequest) (*discovery.RegisterRouteResponse, error) {
	if req.UserId == "" || req.DeviceId == "" || req.GatewayAddr == "" {
		return nil, fmt.Errorf("user_id, device_id and gateway_addr are required")
	}
	if err := s.routeRepo.Register(ctx, req.UserId, req.DeviceId, req.GatewayAddr); err != nil {
		return nil, err
	}
	return &discovery.RegisterRouteResponse{}, nil
}

func (s *DiscoveryService) DeregisterRoute(ctx context.Context, req *discovery.DeregisterRouteRequest) (*discovery.DeregisterRouteResponse, error) {
	if req.UserId == "" || req.DeviceId == "" {
		return nil, fmt.Errorf("user_id and device_id are required")
	}
	if err := s.routeRepo.Unregister(ctx, req.UserId, req.DeviceId); err != nil {
		return nil, err
	}
	return &discovery.DeregisterRouteResponse{}, nil
}

func (s *DiscoveryService) LookupRoute(ctx context.Context, req *discovery.LookupRouteRequest) (*discovery.LookupRouteResponse, error) {
	if req.UserId == "" {
		return nil, fmt.Errorf("user_id is required")
	}
	entries, err := s.routeRepo.Lookup(ctx, req.UserId)
	if err != nil {
		return nil, err
	}
	routes := make([]*discovery.RouteEntry, 0, len(entries))
	for _, e := range entries {
		routes = append(routes, &discovery.RouteEntry{
			DeviceId:    e.DeviceID,
			GatewayAddr: e.GatewayAddr,
		})
	}
	return &discovery.LookupRouteResponse{Routes: routes}, nil
}

func (s *DiscoveryService) BatchLookupRoute(ctx context.Context, req *discovery.BatchLookupRouteRequest) (*discovery.BatchLookupRouteResponse, error) {
	if len(req.UserIds) == 0 {
		return nil, fmt.Errorf("user_ids is required")
	}
	result, err := s.routeRepo.BatchLookup(ctx, req.UserIds)
	if err != nil {
		return nil, err
	}
	routeMap := make(map[string]*discovery.RouteEntryList, len(result))
	for uid, entries := range result {
		routes := make([]*discovery.RouteEntry, 0, len(entries))
		for _, e := range entries {
			routes = append(routes, &discovery.RouteEntry{
				DeviceId:    e.DeviceID,
				GatewayAddr: e.GatewayAddr,
			})
		}
		routeMap[uid] = &discovery.RouteEntryList{Routes: routes}
	}
	return &discovery.BatchLookupRouteResponse{RouteMap: routeMap}, nil
}

// --- Internal notification method ------------------------------------------

// NotifyUsers is an internal method that batch-looks up routes for the given
// users, groups devices by gateway, and pushes a notification to each gateway
// via the gRPC NotifyServiceClient.
func (s *DiscoveryService) NotifyUsers(ctx context.Context, userIDs []string, notifyType string, data map[string]interface{}) error {
	if len(userIDs) == 0 {
		return nil
	}

	// 1. Batch lookup routes.
	routeMap, err := s.routeRepo.BatchLookup(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("notify users: batch lookup: %w", err)
	}

	// 2. Group by gateway — collect user IDs per gateway address.
	gatewayUsers := make(map[string][]string)
	for uid, entries := range routeMap {
		for _, e := range entries {
			gatewayUsers[e.GatewayAddr] = append(gatewayUsers[e.GatewayAddr], uid)
		}
	}

	// 3. Convert data map to map[string]string for proto.
	stringData := make(map[string]string, len(data))
	for k, v := range data {
		stringData[k] = fmt.Sprintf("%v", v)
	}

	// 4. Push notification to each gateway via gRPC.
	var firstErr error
	for gwAddr, uids := range gatewayUsers {
		_, err := s.notifyClient.PushNotification(ctx, &gateway.PushNotificationRequest{
			UserIds: uids,
			Type:    notifyType,
			Data:    stringData,
		})
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("notify gateway %s: %w", gwAddr, err)
			}
		}
	}

	return firstErr
}
