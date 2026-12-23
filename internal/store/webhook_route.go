package store

import "time"

// WebhookRouteStore adapts DB to push.RouteStore without an import cycle in push.
type WebhookRouteStore struct {
	DB *DB
}

func (s WebhookRouteStore) WebhookDeliveryForChat(chatJID string) (string, error) {
	d, err := s.DB.WebhookDeliveryForChat(chatJID)
	return string(d), err
}

func (s WebhookRouteStore) BatchInterval() time.Duration {
	return s.DB.BatchIntervalDuration()
}

func (s WebhookRouteStore) CleanupExpiredRules() (int, error) {
	return s.DB.CleanupExpiredWebhookRules()
}

func (s WebhookRouteStore) CleanupAllRules() (expired, idle int, err error) {
	r, err := s.DB.CleanupWebhookRules()
	return r.ExpiredRemoved, r.IdleRemoved, err
}
