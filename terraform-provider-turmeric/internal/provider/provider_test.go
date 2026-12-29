package provider

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

func TestProviderRegistersResourcesAndDataSources(t *testing.T) {
	ctx := context.Background()
	p := New("0.1.0")()

	var metaResp provider.MetadataResponse
	p.Metadata(ctx, provider.MetadataRequest{}, &metaResp)
	if metaResp.TypeName != "turmeric" {
		t.Fatalf("expected type name turmeric, got %q", metaResp.TypeName)
	}
	if metaResp.Version != "0.1.0" {
		t.Fatalf("expected version 0.1.0, got %q", metaResp.Version)
	}

	var schemaResp provider.SchemaResponse
	p.Schema(ctx, provider.SchemaRequest{}, &schemaResp)
	if schemaResp.Diagnostics.HasError() {
		t.Fatalf("provider schema diagnostics: %v", schemaResp.Diagnostics)
	}

	resources := p.Resources(ctx)
	if len(resources) != 8 {
		t.Fatalf("expected 8 resources, got %d", len(resources))
	}
	for _, fn := range resources {
		r := fn()
		var rSchema resource.SchemaResponse
		r.Schema(ctx, resource.SchemaRequest{}, &rSchema)
		if rSchema.Diagnostics.HasError() {
			t.Fatalf("resource %T schema diagnostics: %v", r, rSchema.Diagnostics)
		}
	}

	dataSources := p.DataSources(ctx)
	if len(dataSources) != 2 {
		t.Fatalf("expected 2 data sources, got %d", len(dataSources))
	}
	for _, fn := range dataSources {
		d := fn()
		var dSchema datasource.SchemaResponse
		d.Schema(ctx, datasource.SchemaRequest{}, &dSchema)
		if dSchema.Diagnostics.HasError() {
			t.Fatalf("datasource %T schema diagnostics: %v", d, dSchema.Diagnostics)
		}
	}
}

func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("decode body %q: %v", string(raw), err)
	}
	return m
}

func mustSchema(t *testing.T, r resource.Resource) tfsdk.Plan {
	t.Helper()
	var sr resource.SchemaResponse
	r.Schema(context.Background(), resource.SchemaRequest{}, &sr)
	if sr.Diagnostics.HasError() {
		t.Fatalf("schema error: %v", sr.Diagnostics)
	}
	return tfsdk.Plan{Schema: sr.Schema}
}

func mustState(t *testing.T, r resource.Resource) tfsdk.State {
	t.Helper()
	var sr resource.SchemaResponse
	r.Schema(context.Background(), resource.SchemaRequest{}, &sr)
	if sr.Diagnostics.HasError() {
		t.Fatalf("schema error: %v", sr.Diagnostics)
	}
	return tfsdk.State{Schema: sr.Schema}
}

func mustDSConfig(t *testing.T, d datasource.DataSource) (tfsdk.Config, tfsdk.State) {
	t.Helper()
	var sr datasource.SchemaResponse
	d.Schema(context.Background(), datasource.SchemaRequest{}, &sr)
	if sr.Diagnostics.HasError() {
		t.Fatalf("datasource schema error: %v", sr.Diagnostics)
	}
	return tfsdk.Config{Schema: sr.Schema}, tfsdk.State{Schema: sr.Schema}
}

func TestProjectResourceAndDataSourceContract(t *testing.T) {
	ctx := context.Background()
	var lastIfMatch, lastManagedBy string
	stored := map[string]any{
		"project": map[string]any{
			"id":            "11111111-1111-1111-1111-111111111111",
			"org_id":        "22222222-2222-2222-2222-222222222222",
			"slug":          "web-app",
			"name":          "Web App",
			"ch_project_id": "web-app",
			"version":       int64(1),
			"managed_by":    "opentofu",
			"created_at":    "2026-01-01T00:00:00Z",
		},
		"origins": []string{"https://app.example.com"},
		"settings": map[string]any{
			"timezone":                       "UTC",
			"retention_days":                 int64(30),
			"network_retention_days":         int64(30),
			"token_ttl_secs":                 int64(3600),
			"edge_config_max_age_secs":       int64(60),
			"consent_mode":                   "opt_in",
			"remote_config_version":          int64(1),
			"remote_config":                  defaultProjectSettingsResp().RemoteConfig,
			"max_events_per_day":             nil,
			"max_replay_bytes_per_day":       nil,
			"max_network_body_bytes_per_day": nil,
			"max_console_records_per_day":    nil,
			"max_concurrent_queries":         int64(4),
			"test_account_filters":           []any{map[string]any{"source": "person", "key": "is_staff", "operator": "is", "values": []any{map[string]any{"type": "bool", "value": true}}}},
		},
		"signing_key": map[string]any{
			"project_id": "11111111-1111-1111-1111-111111111111",
			"kid":        "k-1",
			"active":     true,
		},
	}
	etag := `"11111111-1111-1111-1111-111111111111:1"`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/orgs/22222222-2222-2222-2222-222222222222/projects/web-app":
			lastIfMatch = r.Header.Get("If-Match")
			lastManagedBy = r.Header.Get("X-Turmeric-Managed-By")
			body := decodeBody(t, r)
			if body["managed_by"] != "opentofu" {
				t.Fatalf("expected managed_by=opentofu, got %v", body["managed_by"])
			}
			origins, ok := body["origins"].([]any)
			if !ok || len(origins) == 0 {
				t.Fatalf("expected non-empty origins, got %v", body["origins"])
			}
			if lastIfMatch == "" {
				if body["ch_project_id"] != "web-app" {
					t.Fatalf("expected default ch_project_id=web-app on create, got %v", body["ch_project_id"])
				}
				if s, ok := body["settings"].(map[string]any); ok {
					rc, ok := s["remote_config"].(map[string]any)
					if !ok || len(rc) != 14 {
						t.Fatalf("expected all 14 remote_config keys, got %v", rc)
					}
				}
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(stored)
				return
			}
			if lastIfMatch != etag {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			s, ok := body["settings"].(map[string]any)
			if !ok {
				t.Fatalf("expected settings on update, got %v", body["settings"])
			}
			filters, ok := s["test_account_filters"].([]any)
			if !ok || len(filters) != 1 {
				t.Fatalf("expected existing test_account_filters preserved on update, got %v", s["test_account_filters"])
			}
			stored["project"].(map[string]any)["name"] = body["name"]
			stored["project"].(map[string]any)["version"] = int64(2)
			stored["settings"] = s
			stored["settings"].(map[string]any)["remote_config_version"] = int64(2)
			etag = `"11111111-1111-1111-1111-111111111111:2"`
			w.Header().Set("ETag", etag)
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodGet && (r.URL.Path == "/api/v1/projects/11111111-1111-1111-1111-111111111111" || r.URL.Path == "/api/v1/orgs/22222222-2222-2222-2222-222222222222/projects/web-app"):
			w.Header().Set("ETag", etag)
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/projects/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	c := client.New(srv.URL, "tok", "opentofu")
	res := &ProjectResource{client: c}

	// Create with omitted settings and omitted ch_project_id.
	originsSet, _ := types.SetValueFrom(ctx, types.StringType, []string{"https://app.example.com"})
	createPlan := mustSchema(t, res)
	createModel := ProjectModel{
		OrgID:    types.StringValue("22222222-2222-2222-2222-222222222222"),
		Slug:     types.StringValue("web-app"),
		Name:     types.StringValue("Web App"),
		Origins:  originsSet,
		Settings: types.ObjectNull(settingsAttrTypes),
	}
	if diags := createPlan.Set(ctx, &createModel); diags.HasError() {
		t.Fatalf("plan set: %v", diags)
	}
	createResp := resource.CreateResponse{State: mustState(t, res)}
	res.Create(ctx, resource.CreateRequest{Plan: createPlan}, &createResp)
	if createResp.Diagnostics.HasError() {
		t.Fatalf("create diagnostics: %v", createResp.Diagnostics)
	}
	if lastManagedBy != "opentofu" {
		t.Fatalf("expected X-Turmeric-Managed-By=opentofu, got %q", lastManagedBy)
	}

	// Update name only (settings omitted in plan) -> preserves server settings & test_account_filters, sends If-Match.
	updatePlan := mustSchema(t, res)
	updateModel := ProjectModel{
		ID:       types.StringValue("11111111-1111-1111-1111-111111111111"),
		OrgID:    types.StringValue("22222222-2222-2222-2222-222222222222"),
		Slug:     types.StringValue("web-app"),
		Name:     types.StringValue("Web App Renamed"),
		Origins:  originsSet,
		Settings: types.ObjectNull(settingsAttrTypes),
	}
	if diags := updatePlan.Set(ctx, &updateModel); diags.HasError() {
		t.Fatalf("update plan set: %v", diags)
	}
	updateResp := resource.UpdateResponse{State: mustState(t, res)}
	res.Update(ctx, resource.UpdateRequest{Plan: updatePlan, State: createResp.State}, &updateResp)
	if updateResp.Diagnostics.HasError() {
		t.Fatalf("update diagnostics: %v", updateResp.Diagnostics)
	}
	if lastIfMatch != `"11111111-1111-1111-1111-111111111111:1"` {
		t.Fatalf("expected If-Match on update, got %q", lastIfMatch)
	}
	var updatedState ProjectModel
	if diags := updateResp.State.Get(ctx, &updatedState); diags.HasError() {
		t.Fatalf("get updated state: %v", diags)
	}
	if updatedState.ETag.ValueString() != `"11111111-1111-1111-1111-111111111111:2"` {
		t.Fatalf("unexpected updated etag: %s", updatedState.ETag.ValueString())
	}

	// ImportState (<org_id>/<slug>) followed by Read unwraps full envelope.
	importResp := resource.ImportStateResponse{State: mustState(t, res)}
	res.ImportState(ctx, resource.ImportStateRequest{ID: "22222222-2222-2222-2222-222222222222/web-app"}, &importResp)
	if importResp.Diagnostics.HasError() {
		t.Fatalf("import diagnostics: %v", importResp.Diagnostics)
	}
	readResp := resource.ReadResponse{State: importResp.State}
	res.Read(ctx, resource.ReadRequest{State: importResp.State}, &readResp)
	if readResp.Diagnostics.HasError() {
		t.Fatalf("read after import diagnostics: %v", readResp.Diagnostics)
	}
	var imported ProjectModel
	_ = readResp.State.Get(ctx, &imported)
	if imported.ID.ValueString() != "11111111-1111-1111-1111-111111111111" || imported.Name.ValueString() != "Web App Renamed" {
		t.Fatalf("unexpected imported state: %+v", imported)
	}

	// ImportState (<project_id>) also supported.
	importByID := resource.ImportStateResponse{State: mustState(t, res)}
	res.ImportState(ctx, resource.ImportStateRequest{ID: "11111111-1111-1111-1111-111111111111"}, &importByID)
	if importByID.Diagnostics.HasError() {
		t.Fatalf("import by id diagnostics: %v", importByID.Diagnostics)
	}

	// Data source unwraps envelope.
	ds := &ProjectDataSource{client: c}
	dsCfg, dsState := mustDSConfig(t, ds)
	dsCfg.Raw = tftypes.NewValue(dsCfg.Schema.Type().TerraformType(ctx), map[string]tftypes.Value{
		"id":            tftypes.NewValue(tftypes.String, "11111111-1111-1111-1111-111111111111"),
		"org_id":        tftypes.NewValue(tftypes.String, nil),
		"slug":          tftypes.NewValue(tftypes.String, nil),
		"name":          tftypes.NewValue(tftypes.String, nil),
		"ch_project_id": tftypes.NewValue(tftypes.String, nil),
		"origins":       tftypes.NewValue(tftypes.Set{ElementType: tftypes.String}, nil),
		"settings":      tftypes.NewValue(settingsAttrTypesObjectType(), nil),
		"managed_by":    tftypes.NewValue(tftypes.String, nil),
		"etag":          tftypes.NewValue(tftypes.String, nil),
	})
	dsResp := datasource.ReadResponse{State: dsState}
	ds.Read(ctx, datasource.ReadRequest{Config: dsCfg}, &dsResp)
	if dsResp.Diagnostics.HasError() {
		t.Fatalf("datasource read diagnostics: %v", dsResp.Diagnostics)
	}
	var dsOut ProjectDataModel
	_ = dsResp.State.Get(ctx, &dsOut)
	if dsOut.Slug.ValueString() != "web-app" || dsOut.ChProjectID.ValueString() != "web-app" {
		t.Fatalf("unexpected datasource state: %+v", dsOut)
	}

	// 404 removes resource from state.
	missingState := mustState(t, res)
	_ = missingState.Set(ctx, &ProjectModel{
		ID:       types.StringValue("missing"),
		Origins:  types.SetNull(types.StringType),
		Settings: types.ObjectNull(settingsAttrTypes),
	})
	missingResp := resource.ReadResponse{State: missingState}
	res.Read(ctx, resource.ReadRequest{State: missingState}, &missingResp)
	if !missingResp.State.Raw.IsNull() {
		t.Fatalf("expected 404 project to be removed from state")
	}
}

func settingsAttrTypesObjectType() tftypes.Type {
	return tftypes.Object{
		AttributeTypes: map[string]tftypes.Type{
			"timezone":                 tftypes.String,
			"retention_days":           tftypes.Number,
			"network_retention_days":   tftypes.Number,
			"token_ttl_secs":           tftypes.Number,
			"edge_config_max_age_secs": tftypes.Number,
			"consent_mode":             tftypes.String,
			"remote_config_version":    tftypes.Number,
			"remote_config": tftypes.Object{AttributeTypes: map[string]tftypes.Type{
				"autocapture":       tftypes.Bool,
				"canvas":            tftypes.Bool,
				"console":           tftypes.Bool,
				"errors":            tftypes.Bool,
				"flush_interval_ms": tftypes.Number,
				"frustration":       tftypes.Bool,
				"mask_all_text":     tftypes.Bool,
				"navigation":        tftypes.Bool,
				"network":           tftypes.Bool,
				"network_bodies":    tftypes.Bool,
				"profiling":         tftypes.Bool,
				"replay":            tftypes.Bool,
				"sample_rate":       tftypes.Number,
				"vitals":            tftypes.Bool,
			}},
			"max_events_per_day":             tftypes.Number,
			"max_replay_bytes_per_day":       tftypes.Number,
			"max_network_body_bytes_per_day": tftypes.Number,
			"max_console_records_per_day":    tftypes.Number,
			"max_concurrent_queries":         tftypes.Number,
			"test_account_filters_json":      tftypes.String,
		},
	}
}

func TestEdgeCredentialContract(t *testing.T) {
	ctx := context.Background()
	var createdID, lastDeleteIfMatch, lastManagedBy string
	revoked := false
	etag := ""

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/v1/projects/proj-1/edge-credentials/") {
			t.Fatalf("unexpected path %s %s", r.Method, r.URL.Path)
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/v1/projects/proj-1/edge-credentials/")
		switch r.Method {
		case http.MethodPut:
			lastManagedBy = r.Header.Get("X-Turmeric-Managed-By")
			body := decodeBody(t, r)
			if r.Header.Get("If-Match") == "" {
				createdID = id
				etag = `"` + id + `:1"`
				w.Header().Set("ETag", etag)
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id": id, "project_id": "proj-1", "name": body["name"],
					"created_at": "2026-01-01T00:00:00Z", "revoked_at": nil,
					"version": 1, "managed_by": "opentofu", "secret": "s3cr3t",
				})
				return
			}
			if r.Header.Get("If-Match") != etag {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			etag = `"` + id + `:2"`
			w.Header().Set("ETag", etag)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": id, "project_id": "proj-1", "name": body["name"],
				"created_at": "2026-01-01T00:00:00Z", "revoked_at": nil,
				"version": 2, "managed_by": "opentofu",
			})
		case http.MethodGet:
			var rev any
			if revoked {
				rev = "2026-01-02T00:00:00Z"
			}
			w.Header().Set("ETag", etag)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": id, "project_id": "proj-1", "name": "edge-main",
				"created_at": "2026-01-01T00:00:00Z", "revoked_at": rev,
				"version": 2, "managed_by": "opentofu",
			})
		case http.MethodDelete:
			lastDeleteIfMatch = r.Header.Get("If-Match")
			lastManagedBy = r.Header.Get("X-Turmeric-Managed-By")
			if lastDeleteIfMatch != etag {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			revoked = true
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	res := &EdgeCredentialResource{client: client.New(srv.URL, "tok", "opentofu")}

	// Create uses idempotent PUT with client-generated UUID.
	plan := mustSchema(t, res)
	_ = plan.Set(ctx, &EdgeCredentialModel{ProjectID: types.StringValue("proj-1"), Name: types.StringValue("edge-main")})
	createResp := resource.CreateResponse{State: mustState(t, res)}
	res.Create(ctx, resource.CreateRequest{Plan: plan}, &createResp)
	if createResp.Diagnostics.HasError() {
		t.Fatalf("create diagnostics: %v", createResp.Diagnostics)
	}
	if createdID == "" || lastManagedBy != "opentofu" {
		t.Fatalf("expected PUT with generated UUID and managed_by header, got id=%q hdr=%q", createdID, lastManagedBy)
	}

	// Read preserves secret.
	readResp := resource.ReadResponse{State: createResp.State}
	res.Read(ctx, resource.ReadRequest{State: createResp.State}, &readResp)
	var afterRead EdgeCredentialModel
	_ = readResp.State.Get(ctx, &afterRead)
	if afterRead.Secret.ValueString() != "s3cr3t" {
		t.Fatalf("expected secret preserved on read, got %q", afterRead.Secret.ValueString())
	}

	// Update renames in-place with If-Match and preserves secret.
	updPlan := mustSchema(t, res)
	_ = updPlan.Set(ctx, &EdgeCredentialModel{ProjectID: types.StringValue("proj-1"), Name: types.StringValue("edge-renamed")})
	updResp := resource.UpdateResponse{State: mustState(t, res)}
	res.Update(ctx, resource.UpdateRequest{Plan: updPlan, State: readResp.State}, &updResp)
	if updResp.Diagnostics.HasError() {
		t.Fatalf("update diagnostics: %v", updResp.Diagnostics)
	}
	var afterUpd EdgeCredentialModel
	_ = updResp.State.Get(ctx, &afterUpd)
	if afterUpd.Secret.ValueString() != "s3cr3t" || afterUpd.Name.ValueString() != "edge-renamed" {
		t.Fatalf("unexpected state after update: %+v", afterUpd)
	}

	// Delete fetches fresh ETag even if state ETag is stale!
	staleState := mustState(t, res)
	_ = staleState.Set(ctx, &EdgeCredentialModel{
		ID: types.StringValue(createdID), ProjectID: types.StringValue("proj-1"),
		Name: types.StringValue("edge-renamed"), ETag: types.StringValue(`"stale:0"`),
	})
	delResp := resource.DeleteResponse{}
	res.Delete(ctx, resource.DeleteRequest{State: staleState}, &delResp)
	if delResp.Diagnostics.HasError() {
		t.Fatalf("delete diagnostics: %v", delResp.Diagnostics)
	}
	if lastDeleteIfMatch != etag || lastManagedBy != "opentofu" {
		t.Fatalf("expected fresh ETag %q and managed_by on delete, got %q / %q", etag, lastDeleteIfMatch, lastManagedBy)
	}

	// Read on revoked credential removes from state.
	revokedRead := resource.ReadResponse{State: updResp.State}
	res.Read(ctx, resource.ReadRequest{State: updResp.State}, &revokedRead)
	if !revokedRead.State.Raw.IsNull() {
		t.Fatalf("expected revoked credential removed from state")
	}

	// ImportState sets project_id, id, and empty secret.
	impResp := resource.ImportStateResponse{State: mustState(t, res)}
	res.ImportState(ctx, resource.ImportStateRequest{ID: "proj-1/cred-9"}, &impResp)
	var imp EdgeCredentialModel
	_ = impResp.State.Get(ctx, &imp)
	if imp.ProjectID.ValueString() != "proj-1" || imp.ID.ValueString() != "cred-9" || imp.Secret.ValueString() != "" {
		t.Fatalf("unexpected imported credential: %+v", imp)
	}
}

func TestDefinitionMemberTokenAlertAndOTelContracts(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.EscapedPath() == "/api/v1/projects/p1/definitions/lookup-tables/plans":
			body := decodeBody(t, r)
			if _, hasSpec := body["spec"]; hasSpec {
				t.Fatalf("definition payload must use 'definition', not 'spec'")
			}
			if _, hasDef := body["definition"]; !hasDef {
				t.Fatalf("missing 'definition' key in payload")
			}
			if _, hasRows := body["rows"]; !hasRows {
				t.Fatalf("missing 'rows' key in lookup-tables payload")
			}
			w.Header().Set("ETag", `"def-1:1"`)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "def-1", "project_id": "p1", "kind": "lookup-tables", "name": "plans",
				"definition": body["definition"], "rows": body["rows"], "version": 1, "managed_by": "opentofu",
			})
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/api/v1/projects/p1/definitions/lookup-tables/plans":
			w.Header().Set("ETag", `"def-1:2"`)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "def-1", "project_id": "p1", "kind": "lookup-tables", "name": "plans",
				"definition": map[string]any{"source": map[string]any{"source": "event", "key": "plan"}, "value_type": "string"},
				"rows":       map[string]any{"pro": map[string]any{"type": "string", "value": "Pro Drifted"}},
				"version":    2, "managed_by": "opentofu",
			})
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/orgs/o1/members/alice":
			body := decodeBody(t, r)
			if body["user_id"] != "alice" || body["email"] != "alice@example.com" || body["role"] != "member" {
				t.Fatalf("unexpected member payload: %v", body)
			}
			w.Header().Set("ETag", `"mem-1:1"`)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "mem-1", "org": "o1", "user_id": "alice", "email": "alice@example.com", "role": "member", "version": 1, "managed_by": "opentofu",
			})
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/v1/orgs/o1/api-tokens/"):
			id := strings.TrimPrefix(r.URL.Path, "/api/v1/orgs/o1/api-tokens/")
			body := decodeBody(t, r)
			actor := body["actor"].(map[string]any)
			if actor["type"] != "service_account" || body["min_role"] != "member" {
				t.Fatalf("unexpected api token payload: %v", body)
			}
			w.Header().Set("ETag", `"`+id+`:1"`)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": id, "prefix": "abcd1234", "org": "o1", "actor": actor,
				"project": nil, "scopes": body["scopes"], "min_role": "member",
				"expires_at": nil, "revoked_at": nil, "version": 1, "managed_by": "opentofu",
				"plaintext": "abcd1234secret",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/projects/p1/alerts":
			body := decodeBody(t, r)
			if _, hasManaged := body["managed_by"]; hasManaged {
				t.Fatalf("alert body should not send unused managed_by")
			}
			if body["webhook_url"] != "https://hooks.example.com/a" {
				t.Fatalf("unexpected webhook_url: %v", body["webhook_url"])
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "alert-1", "kind": "metric_threshold"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/projects/p1/otel-export":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.EscapedPath())
		}
	}))
	defer srv.Close()

	c := client.New(srv.URL, "tok", "opentofu")

	// Definition: create + drift detection on Read + slash-safe ImportState.
	defRes := &DefinitionResource{client: c}
	defPlan := mustSchema(t, defRes)
	_ = defPlan.Set(ctx, &DefinitionModel{
		ProjectID:      types.StringValue("p1"),
		Kind:           types.StringValue("lookup-tables"),
		Name:           types.StringValue("plans"),
		DefinitionJSON: types.StringValue(`{"source":{"source":"event","key":"plan"},"value_type":"string"}`),
		RowsJSON:       types.StringValue(`{"pro":{"type":"string","value":"Pro"}}`),
	})
	defCreate := resource.CreateResponse{State: mustState(t, defRes)}
	defRes.Create(ctx, resource.CreateRequest{Plan: defPlan}, &defCreate)
	if defCreate.Diagnostics.HasError() {
		t.Fatalf("definition create diagnostics: %v", defCreate.Diagnostics)
	}
	defRead := resource.ReadResponse{State: defCreate.State}
	defRes.Read(ctx, resource.ReadRequest{State: defCreate.State}, &defRead)
	var defAfter DefinitionModel
	_ = defRead.State.Get(ctx, &defAfter)
	if !strings.Contains(defAfter.RowsJSON.ValueString(), "Pro Drifted") {
		t.Fatalf("expected Read to detect rows drift, got %s", defAfter.RowsJSON.ValueString())
	}
	defImp := resource.ImportStateResponse{State: mustState(t, defRes)}
	defRes.ImportState(ctx, resource.ImportStateRequest{ID: "p1/endpoint-patterns//api/users/:id"}, &defImp)
	var defImpModel DefinitionModel
	_ = defImp.State.Get(ctx, &defImpModel)
	if defImpModel.Name.ValueString() != "/api/users/:id" {
		t.Fatalf("expected slash-preserving definition import name, got %q", defImpModel.Name.ValueString())
	}

	// Member create.
	memRes := &MemberResource{client: c}
	memPlan := mustSchema(t, memRes)
	_ = memPlan.Set(ctx, &MemberModel{
		OrgID:  types.StringValue("o1"),
		UserID: types.StringValue("alice"),
		Email:  types.StringValue("alice@example.com"),
		Role:   types.StringValue("member"),
	})
	memCreate := resource.CreateResponse{State: mustState(t, memRes)}
	memRes.Create(ctx, resource.CreateRequest{Plan: memPlan}, &memCreate)
	if memCreate.Diagnostics.HasError() {
		t.Fatalf("member create diagnostics: %v", memCreate.Diagnostics)
	}

	// API token create reads plaintext response field.
	tokRes := &ApiTokenResource{client: c}
	tokPlan := mustSchema(t, tokRes)
	scopesSet, _ := types.SetValueFrom(ctx, types.StringType, []string{"projects:read"})
	_ = tokPlan.Set(ctx, &ApiTokenModel{
		OrgID:     types.StringValue("o1"),
		ActorType: types.StringValue("service_account"),
		ActorID:   types.StringValue("sa-1"),
		Scopes:    scopesSet,
		MinRole:   types.StringValue("member"),
	})
	tokCreate := resource.CreateResponse{State: mustState(t, tokRes)}
	tokRes.Create(ctx, resource.CreateRequest{Plan: tokPlan}, &tokCreate)
	if tokCreate.Diagnostics.HasError() {
		t.Fatalf("api token create diagnostics: %v", tokCreate.Diagnostics)
	}
	var tokState ApiTokenModel
	_ = tokCreate.State.Get(ctx, &tokState)
	if tokState.Secret.ValueString() != "abcd1234secret" {
		t.Fatalf("expected plaintext secret, got %q", tokState.Secret.ValueString())
	}

	// Alert create sends webhook_url without managed_by body key.
	alertRes := &AlertResource{client: c}
	alertPlan := mustSchema(t, alertRes)
	_ = alertPlan.Set(ctx, &AlertModel{
		ProjectID:   types.StringValue("p1"),
		Name:        types.StringValue("Spike"),
		Kind:        types.StringValue("metric_threshold"),
		Metric:      types.StringValue("error_count"),
		Operator:    types.StringValue("gt"),
		Threshold:   types.Float64Value(10),
		WindowHours: types.Int64Value(1),
		WebhookURL:  types.StringValue("https://hooks.example.com/a"),
		Enabled:     types.BoolValue(true),
	})
	alertCreate := resource.CreateResponse{State: mustState(t, alertRes)}
	alertRes.Create(ctx, resource.CreateRequest{Plan: alertPlan}, &alertCreate)
	if alertCreate.Diagnostics.HasError() {
		t.Fatalf("alert create diagnostics: %v", alertCreate.Diagnostics)
	}

	// OTel export Read removes state on ErrNotFound.
	otelRes := &OTelExportResource{client: c}
	otelState := mustState(t, otelRes)
	_ = otelState.Set(ctx, &OTelModel{
		ProjectID:   types.StringValue("p1"),
		Enabled:     types.BoolValue(true),
		Name:        types.StringValue("web"),
		Namespace:   types.StringValue("ns"),
		Environment: types.StringValue("prod"),
	})
	otelRead := resource.ReadResponse{State: otelState}
	otelRes.Read(ctx, resource.ReadRequest{State: otelState}, &otelRead)
	if otelRead.Diagnostics.HasError() || !otelRead.State.Raw.IsNull() {
		t.Fatalf("expected OTel Read 404 to remove resource cleanly, diags=%v null=%v", otelRead.Diagnostics, otelRead.State.Raw.IsNull())
	}
}
