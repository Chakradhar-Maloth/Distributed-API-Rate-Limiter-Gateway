package config

import "testing"

func TestLoadTenantPoliciesFromJSON(t *testing.T) {
	t.Setenv("TENANT_POLICIES_JSON", `[{"tenant_id":"team-a","algorithm":"token_bucket","limit":10,"burst":20,"window":"1s","refill_per_second":10}]`)

	policies, err := LoadTenantPolicies()
	if err != nil {
		t.Fatalf("LoadTenantPolicies() error = %v", err)
	}

	policy := policies["team-a"]
	if policy.TenantID != "team-a" || policy.Algorithm != AlgorithmTokenBucket {
		t.Fatalf("unexpected policy: %+v", policy)
	}
	if policy.Burst != 20 || policy.RefillPerSecond != 10 {
		t.Fatalf("unexpected token bucket settings: %+v", policy)
	}
	if _, ok := policies["public"]; !ok {
		t.Fatal("public fallback policy was not installed")
	}
}
