package middleware

import (
	"net/http"
	"regexp"
	"unicode"

	"drova/services/user-service/internal/domain"

	"github.com/go-playground/validator/v10"
)

// Registration holds the rules for a new account, for HTTP and gRPC alike.
type Registration struct {
	DisplayName string      `json:"display_name" validate:"required,min=2,max=50"`
	Email       string      `json:"email"        validate:"required,email"`
	Phone       string      `json:"phone"        validate:"required,min=6,max=20,phone"`
	Password    string      `json:"password"     validate:"required,min=8,strongpassword"`
	Role        domain.Role `json:"role"         validate:"required,oneof=rider driver"`
}

func (r Registration) Valid() bool { return validate.Struct(r) == nil }

// Profile holds the rules for a profile change, for HTTP and gRPC alike.
type Profile struct {
	DisplayName string `json:"display_name" validate:"omitempty,min=2,max=50"`
	AvatarURL   string `json:"avatar_url"   validate:"omitempty,max=500"`
	Phone       string `json:"phone"        validate:"omitempty,min=6,max=20,phone"`
	Address     string `json:"address"      validate:"omitempty,max=200"`
}

func (p Profile) Valid() bool { return validate.Struct(p) == nil }

var phoneRx = regexp.MustCompile(`^\+?[0-9][\d\s\-\(\)]{5,18}$`)

func isStrongPassword(s string) bool {
	var hasLower, hasUpper, hasDigit bool
	for _, r := range s {
		switch {
		case unicode.IsLower(r):
			hasLower = true
		case unicode.IsUpper(r):
			hasUpper = true
		case unicode.IsDigit(r):
			hasDigit = true
		}
	}
	return hasLower && hasUpper && hasDigit && len(s) <= 72 // bcrypt rejects more than 72 bytes
}

var validate = func() *validator.Validate {
	v := validator.New()
	_ = v.RegisterValidation("phone", func(fl validator.FieldLevel) bool {
		return phoneRx.MatchString(fl.Field().String())
	})
	_ = v.RegisterValidation("strongpassword", func(fl validator.FieldLevel) bool {
		return isStrongPassword(fl.Field().String())
	})
	return v
}()

func Validate(w http.ResponseWriter, v any) bool {
	if err := validate.Struct(v); err != nil {
		WriteError(w, http.StatusUnprocessableEntity, "validation failed: check required fields and format")
		return false
	}
	return true
}
