package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/boolplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/float64planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/int64planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/objectplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-framework/types/basetypes"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

var (
	_ resource.Resource                = (*ProjectResource)(nil)
	_ resource.ResourceWithImportState = (*ProjectResource)(nil)
)

var remoteConfigAttrTypes = map[string]attr.Type{
	"autocapture":       types.BoolType,
	"canvas":            types.BoolType,
	"console":           types.BoolType,
	"errors":            types.BoolType,
	"flush_interval_ms": types.Int64Type,
	"frustration":       types.BoolType,
	"mask_all_text":     types.BoolType,
	"navigation":        types.BoolType,
	"network":           types.BoolType,
	"network_bodies":    types.BoolType,
	"profiling":         types.BoolType,
	"replay":            types.BoolType,
	"sample_rate":       types.Float64Type,
	"vitals":            types.BoolType,
}

var settingsAttrTypes = map[string]attr.Type{
	"timezone":                       types.StringType,
	"retention_days":                 types.Int64Type,
	"network_retention_days":         types.Int64Type,
	"token_ttl_secs":                 types.Int64Type,
	"edge_config_max_age_secs":       types.Int64Type,
	"consent_mode":                   types.StringType,
	"remote_config_version":          types.Int64Type,
	"remote_config":                  types.ObjectType{AttrTypes: remoteConfigAttrTypes},
	"max_events_per_day":             types.Int64Type,
	"max_replay_bytes_per_day":       types.Int64Type,
	"max_network_body_bytes_per_day": types.Int64Type,
	"max_console_records_per_day":    types.Int64Type,
	"max_concurrent_queries":         types.Int64Type,
	"test_account_filters_json":      types.StringType,
}

type ProjectResource struct {
	client *client.Client
}

type ProjectModel struct {
	ID          types.String `tfsdk:"id"`
	OrgID       types.String `tfsdk:"org_id"`
	Slug        types.String `tfsdk:"slug"`
	Name        types.String `tfsdk:"name"`
	ChProjectID types.String `tfsdk:"ch_project_id"`
	Origins     types.Set    `tfsdk:"origins"`
	Settings    types.Object `tfsdk:"settings"`
	ManagedBy   types.String `tfsdk:"managed_by"`
	ETag        types.String `tfsdk:"etag"`
}

type ProjectSettingsModel struct {
	Timezone                  types.String `tfsdk:"timezone"`
	RetentionDays             types.Int64  `tfsdk:"retention_days"`
	NetworkRetentionDays      types.Int64  `tfsdk:"network_retention_days"`
	TokenTTLSecs              types.Int64  `tfsdk:"token_ttl_secs"`
	EdgeConfigMaxAgeSecs      types.Int64  `tfsdk:"edge_config_max_age_secs"`
	ConsentMode               types.String `tfsdk:"consent_mode"`
	RemoteConfigVersion       types.Int64  `tfsdk:"remote_config_version"`
	RemoteConfig              types.Object `tfsdk:"remote_config"`
	MaxEventsPerDay           types.Int64  `tfsdk:"max_events_per_day"`
	MaxReplayBytesPerDay      types.Int64  `tfsdk:"max_replay_bytes_per_day"`
	MaxNetworkBodyBytesPerDay types.Int64  `tfsdk:"max_network_body_bytes_per_day"`
	MaxConsoleRecordsPerDay   types.Int64  `tfsdk:"max_console_records_per_day"`
	MaxConcurrentQueries      types.Int64  `tfsdk:"max_concurrent_queries"`
	TestAccountFiltersJSON    types.String `tfsdk:"test_account_filters_json"`
}

type RemoteConfigModel struct {
	Autocapture     types.Bool    `tfsdk:"autocapture"`
	Canvas          types.Bool    `tfsdk:"canvas"`
	Console         types.Bool    `tfsdk:"console"`
	Errors          types.Bool    `tfsdk:"errors"`
	FlushIntervalMs types.Int64   `tfsdk:"flush_interval_ms"`
	Frustration     types.Bool    `tfsdk:"frustration"`
	MaskAllText     types.Bool    `tfsdk:"mask_all_text"`
	Navigation      types.Bool    `tfsdk:"navigation"`
	Network         types.Bool    `tfsdk:"network"`
	NetworkBodies   types.Bool    `tfsdk:"network_bodies"`
	Profiling       types.Bool    `tfsdk:"profiling"`
	Replay          types.Bool    `tfsdk:"replay"`
	SampleRate      types.Float64 `tfsdk:"sample_rate"`
	Vitals          types.Bool    `tfsdk:"vitals"`
}

type projectDocumentResp struct {
	Project    projectMetaResp     `json:"project"`
	Origins    []string            `json:"origins"`
	Settings   projectSettingsResp `json:"settings"`
	SigningKey struct {
		KID string `json:"kid"`
	} `json:"signing_key"`
}

type projectMetaResp struct {
	ID          string  `json:"id"`
	OrgID       string  `json:"org_id"`
	Slug        string  `json:"slug"`
	Name        string  `json:"name"`
	ChProjectID string  `json:"ch_project_id"`
	Version     int64   `json:"version"`
	ManagedBy   *string `json:"managed_by"`
	CreatedAt   string  `json:"created_at"`
}

type projectSettingsResp struct {
	Timezone                  string           `json:"timezone"`
	RetentionDays             int64            `json:"retention_days"`
	NetworkRetentionDays      int64            `json:"network_retention_days"`
	TokenTTLSecs              int64            `json:"token_ttl_secs"`
	EdgeConfigMaxAgeSecs      int64            `json:"edge_config_max_age_secs"`
	ConsentMode               string           `json:"consent_mode"`
	RemoteConfigVersion       int64            `json:"remote_config_version"`
	RemoteConfig              remoteConfigResp `json:"remote_config"`
	MaxEventsPerDay           *int64           `json:"max_events_per_day"`
	MaxReplayBytesPerDay      *int64           `json:"max_replay_bytes_per_day"`
	MaxNetworkBodyBytesPerDay *int64           `json:"max_network_body_bytes_per_day"`
	MaxConsoleRecordsPerDay   *int64           `json:"max_console_records_per_day"`
	MaxConcurrentQueries      int64            `json:"max_concurrent_queries"`
	TestAccountFilters        json.RawMessage  `json:"test_account_filters"`
}

type remoteConfigResp struct {
	Autocapture     bool    `json:"autocapture"`
	Canvas          bool    `json:"canvas"`
	Console         bool    `json:"console"`
	Errors          bool    `json:"errors"`
	FlushIntervalMs int64   `json:"flush_interval_ms"`
	Frustration     bool    `json:"frustration"`
	MaskAllText     bool    `json:"mask_all_text"`
	Navigation      bool    `json:"navigation"`
	Network         bool    `json:"network"`
	NetworkBodies   bool    `json:"network_bodies"`
	Profiling       bool    `json:"profiling"`
	Replay          bool    `json:"replay"`
	SampleRate      float64 `json:"sample_rate"`
	Vitals          bool    `json:"vitals"`
}

func defaultProjectSettingsResp() projectSettingsResp {
	return projectSettingsResp{
		Timezone:             "UTC",
		RetentionDays:        30,
		NetworkRetentionDays: 30,
		TokenTTLSecs:         3600,
		EdgeConfigMaxAgeSecs: 60,
		ConsentMode:          "opt_in",
		RemoteConfigVersion:  1,
		RemoteConfig: remoteConfigResp{
			Autocapture:     true,
			Canvas:          false,
			Console:         true,
			Errors:          true,
			FlushIntervalMs: 3000,
			Frustration:     true,
			MaskAllText:     false,
			Navigation:      true,
			Network:         true,
			NetworkBodies:   true,
			Profiling:       false,
			Replay:          true,
			SampleRate:      1.0,
			Vitals:          true,
		},
		MaxConcurrentQueries: 4,
		TestAccountFilters:   json.RawMessage("[]"),
	}
}

func NewProjectResource() resource.Resource { return &ProjectResource{} }

func (r *ProjectResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_project"
}

func projectSettingsSchemaAttributes() map[string]schema.Attribute {
	return map[string]schema.Attribute{
		"timezone": schema.StringAttribute{
			Optional:    true,
			Computed:    true,
			Description: "IANA timezone used for query buckets (default UTC).",
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.UseStateForUnknown(),
			},
		},
		"retention_days": schema.Int64Attribute{
			Optional:    true,
			Computed:    true,
			Description: "Event/telemetry retention in days (>= 1, default 30).",
			PlanModifiers: []planmodifier.Int64{
				int64planmodifier.UseStateForUnknown(),
			},
		},
		"network_retention_days": schema.Int64Attribute{
			Optional:    true,
			Computed:    true,
			Description: "Network record retention in days (>= 1, default 30).",
			PlanModifiers: []planmodifier.Int64{
				int64planmodifier.UseStateForUnknown(),
			},
		},
		"token_ttl_secs": schema.Int64Attribute{
			Optional:    true,
			Computed:    true,
			Description: "Edge-minted ingest token TTL in seconds (10..86400, default 3600).",
			PlanModifiers: []planmodifier.Int64{
				int64planmodifier.UseStateForUnknown(),
			},
		},
		"edge_config_max_age_secs": schema.Int64Attribute{
			Optional:    true,
			Computed:    true,
			Description: "Edge config Cache-Control max-age in seconds (1..3600, default 60).",
			PlanModifiers: []planmodifier.Int64{
				int64planmodifier.UseStateForUnknown(),
			},
		},
		"consent_mode": schema.StringAttribute{
			Optional:    true,
			Computed:    true,
			Description: "Consent mode: opt_in or full (default opt_in).",
			Validators: []validator.String{
				oneOfValidator{allowed: []string{"opt_in", "full"}},
			},
			PlanModifiers: []planmodifier.String{
				stringplanmodifier.UseStateForUnknown(),
			},
		},
		"remote_config_version": schema.Int64Attribute{
			Computed:    true,
			Description: "Server-owned version counter incremented whenever remote_config changes.",
		},
		"remote_config": schema.SingleNestedAttribute{
			Optional:    true,
			Computed:    true,
			Description: "Browser SDK remote configuration served via edge config (all 14 keys).",
			PlanModifiers: []planmodifier.Object{
				objectplanmodifier.UseStateForUnknown(),
			},
			Attributes: map[string]schema.Attribute{
				"autocapture": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"canvas": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"console": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"errors": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"flush_interval_ms": schema.Int64Attribute{
					Optional:      true,
					Computed:      true,
					Description:   "SDK flush interval in milliseconds (>= 100, default 3000).",
					PlanModifiers: []planmodifier.Int64{int64planmodifier.UseStateForUnknown()},
				},
				"frustration": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"mask_all_text": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"navigation": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"network": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"network_bodies": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"profiling": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"replay": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
				"sample_rate": schema.Float64Attribute{
					Optional:      true,
					Computed:      true,
					Description:   "Session sampling rate between 0.0 and 1.0 (default 1.0).",
					PlanModifiers: []planmodifier.Float64{float64planmodifier.UseStateForUnknown()},
				},
				"vitals": schema.BoolAttribute{
					Optional:      true,
					Computed:      true,
					PlanModifiers: []planmodifier.Bool{boolplanmodifier.UseStateForUnknown()},
				},
			},
		},
		"max_events_per_day": schema.Int64Attribute{
			Optional:      true,
			Computed:      true,
			Description:   "Daily events quota (>= 0; omit/null for unlimited).",
			PlanModifiers: []planmodifier.Int64{int64planmodifier.UseStateForUnknown()},
		},
		"max_replay_bytes_per_day": schema.Int64Attribute{
			Optional:      true,
			Computed:      true,
			Description:   "Daily replay bytes quota (>= 0; omit/null for unlimited).",
			PlanModifiers: []planmodifier.Int64{int64planmodifier.UseStateForUnknown()},
		},
		"max_network_body_bytes_per_day": schema.Int64Attribute{
			Optional:      true,
			Computed:      true,
			Description:   "Daily network body bytes quota (>= 0; omit/null for unlimited).",
			PlanModifiers: []planmodifier.Int64{int64planmodifier.UseStateForUnknown()},
		},
		"max_console_records_per_day": schema.Int64Attribute{
			Optional:      true,
			Computed:      true,
			Description:   "Daily console records quota (>= 0; omit/null for unlimited).",
			PlanModifiers: []planmodifier.Int64{int64planmodifier.UseStateForUnknown()},
		},
		"max_concurrent_queries": schema.Int64Attribute{
			Optional:      true,
			Computed:      true,
			Description:   "Maximum concurrent query leases (1..1000, default 4).",
			PlanModifiers: []planmodifier.Int64{int64planmodifier.UseStateForUnknown()},
		},
		"test_account_filters_json": schema.StringAttribute{
			Optional:      true,
			Computed:      true,
			Description:   "JSON-encoded list of PropertyFilter rules marking test accounts (default []).",
			PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
		},
	}
}

func (r *ProjectResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a Turmeric project under an organization. Import ID format: <org_id>/<slug> (or <project_id>).",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"org_id": schema.StringAttribute{
				Required:    true,
				Description: "Organization UUID or slug.",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"slug": schema.StringAttribute{
				Required:    true,
				Description: "Project slug (natural key within the org).",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"name": schema.StringAttribute{
				Required:    true,
				Description: "Display name of the project.",
			},
			"ch_project_id": schema.StringAttribute{
				Optional:    true,
				Computed:    true,
				Description: "Immutable ClickHouse project_id (defaults to slug on create).",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
					stringplanmodifier.RequiresReplace(),
				},
			},
			"origins": schema.SetAttribute{
				Required:    true,
				ElementType: types.StringType,
				Description: "Allowed browser origins (scheme://host[:port], non-empty).",
			},
			"settings": schema.SingleNestedAttribute{
				Optional:    true,
				Computed:    true,
				Description: "Project settings document; omitted fields preserve server defaults on create and current stored values on update.",
				PlanModifiers: []planmodifier.Object{
					objectplanmodifier.UseStateForUnknown(),
				},
				Attributes: projectSettingsSchemaAttributes(),
			},
			"managed_by": schema.StringAttribute{
				Computed:    true,
				Description: "Current owner marker stored on the server.",
			},
			"etag": schema.StringAttribute{
				Computed:    true,
				Description: "Strong HTTP ETag returned by the server for optimistic concurrency.",
			},
		},
	}
}

func (r *ProjectResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func originsFromSet(ctx context.Context, s types.Set) ([]string, diag.Diagnostics) {
	var origins []string
	diags := s.ElementsAs(ctx, &origins, false)
	sort.Strings(origins)
	return origins, diags
}

func settingsRespFromObject(ctx context.Context, obj types.Object, fallback projectSettingsResp) (projectSettingsResp, diag.Diagnostics) {
	var diags diag.Diagnostics
	out := fallback
	if obj.IsNull() || obj.IsUnknown() {
		return out, diags
	}
	var m ProjectSettingsModel
	diags.Append(obj.As(ctx, &m, basetypes.ObjectAsOptions{})...)
	if diags.HasError() {
		return out, diags
	}
	if !m.Timezone.IsNull() && !m.Timezone.IsUnknown() {
		out.Timezone = m.Timezone.ValueString()
	}
	if !m.RetentionDays.IsNull() && !m.RetentionDays.IsUnknown() {
		out.RetentionDays = m.RetentionDays.ValueInt64()
	}
	if !m.NetworkRetentionDays.IsNull() && !m.NetworkRetentionDays.IsUnknown() {
		out.NetworkRetentionDays = m.NetworkRetentionDays.ValueInt64()
	}
	if !m.TokenTTLSecs.IsNull() && !m.TokenTTLSecs.IsUnknown() {
		out.TokenTTLSecs = m.TokenTTLSecs.ValueInt64()
	}
	if !m.EdgeConfigMaxAgeSecs.IsNull() && !m.EdgeConfigMaxAgeSecs.IsUnknown() {
		out.EdgeConfigMaxAgeSecs = m.EdgeConfigMaxAgeSecs.ValueInt64()
	}
	if !m.ConsentMode.IsNull() && !m.ConsentMode.IsUnknown() {
		out.ConsentMode = m.ConsentMode.ValueString()
	}
	if !m.MaxEventsPerDay.IsNull() && !m.MaxEventsPerDay.IsUnknown() {
		v := m.MaxEventsPerDay.ValueInt64()
		out.MaxEventsPerDay = &v
	}
	if !m.MaxReplayBytesPerDay.IsNull() && !m.MaxReplayBytesPerDay.IsUnknown() {
		v := m.MaxReplayBytesPerDay.ValueInt64()
		out.MaxReplayBytesPerDay = &v
	}
	if !m.MaxNetworkBodyBytesPerDay.IsNull() && !m.MaxNetworkBodyBytesPerDay.IsUnknown() {
		v := m.MaxNetworkBodyBytesPerDay.ValueInt64()
		out.MaxNetworkBodyBytesPerDay = &v
	}
	if !m.MaxConsoleRecordsPerDay.IsNull() && !m.MaxConsoleRecordsPerDay.IsUnknown() {
		v := m.MaxConsoleRecordsPerDay.ValueInt64()
		out.MaxConsoleRecordsPerDay = &v
	}
	if !m.MaxConcurrentQueries.IsNull() && !m.MaxConcurrentQueries.IsUnknown() {
		out.MaxConcurrentQueries = m.MaxConcurrentQueries.ValueInt64()
	}
	if !m.TestAccountFiltersJSON.IsNull() && !m.TestAccountFiltersJSON.IsUnknown() {
		raw := strings.TrimSpace(m.TestAccountFiltersJSON.ValueString())
		if raw == "" {
			raw = "[]"
		}
		var arr []any
		if err := json.Unmarshal([]byte(raw), &arr); err != nil {
			diags.AddError("Invalid test_account_filters_json", fmt.Sprintf("must be a valid JSON array: %v", err))
			return out, diags
		}
		out.TestAccountFilters = json.RawMessage(raw)
	}
	if !m.RemoteConfig.IsNull() && !m.RemoteConfig.IsUnknown() {
		var rc RemoteConfigModel
		diags.Append(m.RemoteConfig.As(ctx, &rc, basetypes.ObjectAsOptions{})...)
		if diags.HasError() {
			return out, diags
		}
		if !rc.Autocapture.IsNull() && !rc.Autocapture.IsUnknown() {
			out.RemoteConfig.Autocapture = rc.Autocapture.ValueBool()
		}
		if !rc.Canvas.IsNull() && !rc.Canvas.IsUnknown() {
			out.RemoteConfig.Canvas = rc.Canvas.ValueBool()
		}
		if !rc.Console.IsNull() && !rc.Console.IsUnknown() {
			out.RemoteConfig.Console = rc.Console.ValueBool()
		}
		if !rc.Errors.IsNull() && !rc.Errors.IsUnknown() {
			out.RemoteConfig.Errors = rc.Errors.ValueBool()
		}
		if !rc.FlushIntervalMs.IsNull() && !rc.FlushIntervalMs.IsUnknown() {
			out.RemoteConfig.FlushIntervalMs = rc.FlushIntervalMs.ValueInt64()
		}
		if !rc.Frustration.IsNull() && !rc.Frustration.IsUnknown() {
			out.RemoteConfig.Frustration = rc.Frustration.ValueBool()
		}
		if !rc.MaskAllText.IsNull() && !rc.MaskAllText.IsUnknown() {
			out.RemoteConfig.MaskAllText = rc.MaskAllText.ValueBool()
		}
		if !rc.Navigation.IsNull() && !rc.Navigation.IsUnknown() {
			out.RemoteConfig.Navigation = rc.Navigation.ValueBool()
		}
		if !rc.Network.IsNull() && !rc.Network.IsUnknown() {
			out.RemoteConfig.Network = rc.Network.ValueBool()
		}
		if !rc.NetworkBodies.IsNull() && !rc.NetworkBodies.IsUnknown() {
			out.RemoteConfig.NetworkBodies = rc.NetworkBodies.ValueBool()
		}
		if !rc.Profiling.IsNull() && !rc.Profiling.IsUnknown() {
			out.RemoteConfig.Profiling = rc.Profiling.ValueBool()
		}
		if !rc.Replay.IsNull() && !rc.Replay.IsUnknown() {
			out.RemoteConfig.Replay = rc.Replay.ValueBool()
		}
		if !rc.SampleRate.IsNull() && !rc.SampleRate.IsUnknown() {
			out.RemoteConfig.SampleRate = rc.SampleRate.ValueFloat64()
		}
		if !rc.Vitals.IsNull() && !rc.Vitals.IsUnknown() {
			out.RemoteConfig.Vitals = rc.Vitals.ValueBool()
		}
	}
	return out, diags
}

func settingsPayload(s projectSettingsResp) map[string]any {
	rc := map[string]any{
		"autocapture":       s.RemoteConfig.Autocapture,
		"canvas":            s.RemoteConfig.Canvas,
		"console":           s.RemoteConfig.Console,
		"errors":            s.RemoteConfig.Errors,
		"flush_interval_ms": s.RemoteConfig.FlushIntervalMs,
		"frustration":       s.RemoteConfig.Frustration,
		"mask_all_text":     s.RemoteConfig.MaskAllText,
		"navigation":        s.RemoteConfig.Navigation,
		"network":           s.RemoteConfig.Network,
		"network_bodies":    s.RemoteConfig.NetworkBodies,
		"profiling":         s.RemoteConfig.Profiling,
		"replay":            s.RemoteConfig.Replay,
		"sample_rate":       s.RemoteConfig.SampleRate,
		"vitals":            s.RemoteConfig.Vitals,
	}
	payload := map[string]any{
		"timezone":                       s.Timezone,
		"retention_days":                 s.RetentionDays,
		"network_retention_days":         s.NetworkRetentionDays,
		"token_ttl_secs":                 s.TokenTTLSecs,
		"edge_config_max_age_secs":       s.EdgeConfigMaxAgeSecs,
		"consent_mode":                   s.ConsentMode,
		"remote_config":                  rc,
		"max_events_per_day":             s.MaxEventsPerDay,
		"max_replay_bytes_per_day":       s.MaxReplayBytesPerDay,
		"max_network_body_bytes_per_day": s.MaxNetworkBodyBytesPerDay,
		"max_console_records_per_day":    s.MaxConsoleRecordsPerDay,
		"max_concurrent_queries":         s.MaxConcurrentQueries,
	}
	if len(s.TestAccountFilters) > 0 {
		payload["test_account_filters"] = s.TestAccountFilters
	} else {
		payload["test_account_filters"] = []any{}
	}
	return payload
}

func settingsObjectFromResp(ctx context.Context, s projectSettingsResp, prior types.Object) (types.Object, diag.Diagnostics) {
	var diags diag.Diagnostics
	rcObj, d := types.ObjectValueFrom(ctx, remoteConfigAttrTypes, RemoteConfigModel{
		Autocapture:     types.BoolValue(s.RemoteConfig.Autocapture),
		Canvas:          types.BoolValue(s.RemoteConfig.Canvas),
		Console:         types.BoolValue(s.RemoteConfig.Console),
		Errors:          types.BoolValue(s.RemoteConfig.Errors),
		FlushIntervalMs: types.Int64Value(s.RemoteConfig.FlushIntervalMs),
		Frustration:     types.BoolValue(s.RemoteConfig.Frustration),
		MaskAllText:     types.BoolValue(s.RemoteConfig.MaskAllText),
		Navigation:      types.BoolValue(s.RemoteConfig.Navigation),
		Network:         types.BoolValue(s.RemoteConfig.Network),
		NetworkBodies:   types.BoolValue(s.RemoteConfig.NetworkBodies),
		Profiling:       types.BoolValue(s.RemoteConfig.Profiling),
		Replay:          types.BoolValue(s.RemoteConfig.Replay),
		SampleRate:      types.Float64Value(s.RemoteConfig.SampleRate),
		Vitals:          types.BoolValue(s.RemoteConfig.Vitals),
	})
	diags.Append(d...)
	if diags.HasError() {
		return types.ObjectNull(settingsAttrTypes), diags
	}

	rawFilters := s.TestAccountFilters
	if len(rawFilters) == 0 {
		rawFilters = json.RawMessage("[]")
	}
	filtersStr := compactJSON(rawFilters)
	if !prior.IsNull() && !prior.IsUnknown() {
		var priorModel ProjectSettingsModel
		if prior.As(ctx, &priorModel, basetypes.ObjectAsOptions{}).HasError() == false &&
			!priorModel.TestAccountFiltersJSON.IsNull() &&
			!priorModel.TestAccountFiltersJSON.IsUnknown() &&
			jsonEqual([]byte(priorModel.TestAccountFiltersJSON.ValueString()), rawFilters) {
			filtersStr = priorModel.TestAccountFiltersJSON.ValueString()
		}
	}

	obj, d := types.ObjectValueFrom(ctx, settingsAttrTypes, ProjectSettingsModel{
		Timezone:                  types.StringValue(s.Timezone),
		RetentionDays:             types.Int64Value(s.RetentionDays),
		NetworkRetentionDays:      types.Int64Value(s.NetworkRetentionDays),
		TokenTTLSecs:              types.Int64Value(s.TokenTTLSecs),
		EdgeConfigMaxAgeSecs:      types.Int64Value(s.EdgeConfigMaxAgeSecs),
		ConsentMode:               types.StringValue(s.ConsentMode),
		RemoteConfigVersion:       types.Int64Value(s.RemoteConfigVersion),
		RemoteConfig:              rcObj,
		MaxEventsPerDay:           nullableInt64(s.MaxEventsPerDay),
		MaxReplayBytesPerDay:      nullableInt64(s.MaxReplayBytesPerDay),
		MaxNetworkBodyBytesPerDay: nullableInt64(s.MaxNetworkBodyBytesPerDay),
		MaxConsoleRecordsPerDay:   nullableInt64(s.MaxConsoleRecordsPerDay),
		MaxConcurrentQueries:      types.Int64Value(s.MaxConcurrentQueries),
		TestAccountFiltersJSON:    types.StringValue(filtersStr),
	})
	diags.Append(d...)
	return obj, diags
}

func (r *ProjectResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan ProjectModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	origins, diags := originsFromSet(ctx, plan.Origins)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	chProjectID := plan.Slug.ValueString()
	if !plan.ChProjectID.IsNull() && !plan.ChProjectID.IsUnknown() && plan.ChProjectID.ValueString() != "" {
		chProjectID = plan.ChProjectID.ValueString()
	}

	payload := map[string]any{
		"slug":          plan.Slug.ValueString(),
		"name":          plan.Name.ValueString(),
		"ch_project_id": chProjectID,
		"origins":       origins,
		"managed_by":    r.client.ManagedBy,
	}
	if !plan.Settings.IsNull() && !plan.Settings.IsUnknown() {
		s, diags := settingsRespFromObject(ctx, plan.Settings, defaultProjectSettingsResp())
		resp.Diagnostics.Append(diags...)
		if resp.Diagnostics.HasError() {
			return
		}
		payload["settings"] = settingsPayload(s)
	}

	var out projectDocumentResp
	etag, err := r.client.DoJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/orgs/%s/projects/%s", plan.OrgID.ValueString(), plan.Slug.ValueString()), payload, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Project Failed", err.Error())
		return
	}
	resp.Diagnostics.Append(applyProjectResp(ctx, &plan, out, etag, plan.Settings)...)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ProjectResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state ProjectModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	var path string
	if !state.ID.IsNull() && !state.ID.IsUnknown() && state.ID.ValueString() != "" {
		path = fmt.Sprintf("/api/v1/projects/%s", state.ID.ValueString())
	} else {
		path = fmt.Sprintf("/api/v1/orgs/%s/projects/%s", state.OrgID.ValueString(), state.Slug.ValueString())
	}

	var out projectDocumentResp
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Project Failed", err.Error())
		return
	}
	resp.Diagnostics.Append(applyProjectResp(ctx, &state, out, etag, state.Settings)...)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *ProjectResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state ProjectModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	origins, diags := originsFromSet(ctx, plan.Origins)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	baseSettings, diags := settingsRespFromObject(ctx, state.Settings, defaultProjectSettingsResp())
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	mergedSettings, diags := settingsRespFromObject(ctx, plan.Settings, baseSettings)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	payload := map[string]any{
		"slug":       plan.Slug.ValueString(),
		"name":       plan.Name.ValueString(),
		"origins":    origins,
		"settings":   settingsPayload(mergedSettings),
		"managed_by": r.client.ManagedBy,
	}

	var out projectDocumentResp
	etag, err := r.client.DoJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/orgs/%s/projects/%s", plan.OrgID.ValueString(), plan.Slug.ValueString()), payload, state.ETag.ValueString(), &out)
	if err != nil {
		resp.Diagnostics.AddError("Update Project Failed", err.Error())
		return
	}
	resp.Diagnostics.Append(applyProjectResp(ctx, &plan, out, etag, plan.Settings)...)
	if resp.Diagnostics.HasError() {
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ProjectResource) Delete(_ context.Context, _ resource.DeleteRequest, _ *resource.DeleteResponse) {
	// Turmeric preserves project telemetry by default; removing from state releases IaC tracking.
}

func (r *ProjectResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	id := strings.TrimSpace(req.ID)
	if id == "" {
		resp.Diagnostics.AddError("Invalid Import ID", "Provide <org_id>/<slug> or <project_id>.")
		return
	}
	var state ProjectModel
	state.Origins = types.SetNull(types.StringType)
	state.Settings = types.ObjectNull(settingsAttrTypes)
	if orgID, slug, ok := strings.Cut(id, "/"); ok {
		if orgID == "" || slug == "" || strings.Contains(slug, "/") {
			resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <org_id>/<slug> or <project_id>.")
			return
		}
		state.OrgID = types.StringValue(orgID)
		state.Slug = types.StringValue(slug)
	} else {
		state.ID = types.StringValue(id)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func applyProjectResp(ctx context.Context, m *ProjectModel, out projectDocumentResp, etag string, priorSettings types.Object) diag.Diagnostics {
	var diags diag.Diagnostics
	originsSet, d := types.SetValueFrom(ctx, types.StringType, out.Origins)
	diags.Append(d...)
	settingsObj, d := settingsObjectFromResp(ctx, out.Settings, priorSettings)
	diags.Append(d...)
	if diags.HasError() {
		return diags
	}
	m.ID = types.StringValue(out.Project.ID)
	m.OrgID = types.StringValue(out.Project.OrgID)
	m.Slug = types.StringValue(out.Project.Slug)
	m.Name = types.StringValue(out.Project.Name)
	m.ChProjectID = types.StringValue(out.Project.ChProjectID)
	m.Origins = originsSet
	m.Settings = settingsObj
	m.ManagedBy = nullableString(out.Project.ManagedBy)
	m.ETag = types.StringValue(etag)
	return diags
}
