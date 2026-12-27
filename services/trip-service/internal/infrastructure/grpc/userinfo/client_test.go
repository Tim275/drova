package userinfo

import (
	"context"
	"testing"
	"time"

	pbu "drova/shared/proto/user"

	"google.golang.org/grpc"
)

type hangingUsers struct{ pbu.UserServiceClient }

func (hangingUsers) GetUser(ctx context.Context, _ *pbu.GetUserRequest, _ ...grpc.CallOption) (*pbu.UserResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestGetRiderInfo_LeavesTimeForTheCaller(t *testing.T) {
	defer func(d time.Duration) { lookupTimeout = d }(lookupTimeout)
	lookupTimeout = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if name, _ := New(hangingUsers{}).GetRiderInfo(ctx, "7"); name != "" || ctx.Err() != nil {
		t.Fatalf("name %q, caller context %v", name, ctx.Err())
	}
}
