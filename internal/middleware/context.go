package middleware

import "context"

type contextKey int

const (
	requestIDKey contextKey = iota
	tenantIDKey
	tenantTierKey
)

// WithRequestID returns a copy of ctx carrying the validated request ID.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

// RequestIDFromContext extracts the request ID stored by RequestID middleware.
func RequestIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	id, ok := ctx.Value(requestIDKey).(string)
	if !ok || id == "" {
		return "", false
	}
	return id, true
}

// WithTenantID returns a copy of ctx carrying the authenticated tenant ID.
func WithTenantID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, tenantIDKey, id)
}

// TenantIDFromContext extracts the authenticated tenant ID from ctx.
func TenantIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	id, ok := ctx.Value(tenantIDKey).(string)
	if !ok || id == "" {
		return "", false
	}
	return id, true
}

// WithTenantTier returns a copy of ctx carrying the authenticated tenant's plan tier.
func WithTenantTier(ctx context.Context, tier string) context.Context {
	return context.WithValue(ctx, tenantTierKey, tier)
}

// TenantTierFromContext extracts the authenticated tenant's plan tier from ctx.
func TenantTierFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	tier, ok := ctx.Value(tenantTierKey).(string)
	if !ok || tier == "" {
		return "", false
	}
	return tier, true
}

