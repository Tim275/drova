package grpc_handler

import (
	"context"
	"strings"
	"testing"

	pb "drova/shared/proto/user"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The service is nil: a request that got past validation would panic.
func TestRegister_AppliesTheHTTPRules(t *testing.T) {
	h := New(nil, nil, nil, zap.NewNop().Sugar())
	bad := map[string]func(*pb.RegisterRequest){
		"admin role":    func(r *pb.RegisterRequest) { r.Role = "admin" },
		"weak password": func(r *pb.RegisterRequest) { r.Password = "a" },
		"bad email":     func(r *pb.RegisterRequest) { r.Email = "x" },
		"no phone":      func(r *pb.RegisterRequest) { r.Phone = "" },
	}
	for name, mutate := range bad {
		t.Run(name, func(t *testing.T) {
			req := &pb.RegisterRequest{
				DisplayName: "Max Muster", Email: "max@example.com", Phone: "+491234567890",
				Password: "Passw0rd", Role: "rider",
			}
			mutate(req)
			if _, err := h.Register(context.Background(), req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("want InvalidArgument, got %v", err)
			}
		})
	}
}

func TestUpdateProfile_AppliesTheHTTPRules(t *testing.T) {
	h := New(nil, nil, nil, zap.NewNop().Sugar())
	bad := map[string]*pb.UpdateProfileRequest{
		"short name":  {DisplayName: "x"},
		"bad phone":   {Phone: "<script>"},
		"long avatar": {AvatarUrl: strings.Repeat("a", 501)},
	}
	for name, req := range bad {
		t.Run(name, func(t *testing.T) {
			if _, err := h.UpdateProfile(context.Background(), req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("want InvalidArgument, got %v", err)
			}
		})
	}
}
