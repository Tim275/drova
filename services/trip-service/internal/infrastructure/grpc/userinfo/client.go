package userinfo

import (
	"context"
	"strconv"
	"time"

	pbu "drova/shared/proto/user"
)

var lookupTimeout = 2 * time.Second

type Client struct {
	grpc pbu.UserServiceClient
}

func New(grpc pbu.UserServiceClient) *Client {
	return &Client{grpc: grpc}
}

func (c *Client) GetRiderInfo(ctx context.Context, userID string) (name, avatar string) {
	id, err := strconv.ParseInt(userID, 10, 64)
	if err != nil {
		return "", ""
	}
	// name and picture are optional, a slow user-service must not use up the caller's deadline
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	resp, err := c.grpc.GetUser(ctx, &pbu.GetUserRequest{UserId: id})
	if err != nil {
		return "", ""
	}
	return resp.GetDisplayName(), resp.GetAvatarUrl()
}
