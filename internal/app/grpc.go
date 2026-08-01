package app

import (
	"context"

	ordersv1 "github.com/aniqaqil/learn-kafka/gen/orders/v1"
	"github.com/aniqaqil/learn-kafka/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	ordersv1.UnimplementedOrderServiceServer
	orders *Orders
}

func NewGRPCServer(orders *Orders) *GRPCServer { return &GRPCServer{orders: orders} }

func (s *GRPCServer) CreateOrder(ctx context.Context, request *ordersv1.CreateOrderRequest) (*ordersv1.CreateOrderResponse, error) {
	command := domain.CreateOrder{
		CustomerID: request.GetCustomerId(), SKU: request.GetSku(), Quantity: request.GetQuantity(),
		AmountCents: request.GetAmountCents(), FailureMode: request.GetFailureMode(), ProcessingDelayMS: request.GetProcessingDelayMs(),
	}
	command.Normalize()
	if err := command.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	accepted, err := s.orders.Create(ctx, command)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "broker did not confirm the event")
	}
	return &ordersv1.CreateOrderResponse{OrderId: accepted.OrderID, EventId: accepted.EventID, Status: accepted.Status, Broker: accepted.Broker}, nil
}
