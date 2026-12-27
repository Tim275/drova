package main

import (
	"drova/shared/contracts"
	pb "drova/shared/proto/trip"
)

type previewTripRequest struct {
	Pickup         contracts.Coordinate `json:"pickup"`
	Destination    contracts.Coordinate `json:"destination"`
	PickupAddress  string               `json:"pickupAddress"`
	DropoffAddress string               `json:"dropoffAddress"`
}

func (p *previewTripRequest) toProto(userID string) *pb.PreviewTripRequest {
	return &pb.PreviewTripRequest{
		UserID: userID,
		StartLocation: &pb.Coordinate{
			Latitude:  p.Pickup.Latitude,
			Longitude: p.Pickup.Longitude,
		},
		EndLocation: &pb.Coordinate{
			Latitude:  p.Destination.Latitude,
			Longitude: p.Destination.Longitude,
		},
		PickupAddress:  p.PickupAddress,
		DropoffAddress: p.DropoffAddress,
	}
}

type startTripRequest struct {
	RideFareID string `json:"rideFareID"`
}

func (c *startTripRequest) toProto(userID string) *pb.CreateTripRequest {
	return &pb.CreateTripRequest{
		RideFareID: c.RideFareID,
		UserID:     userID,
	}
}
