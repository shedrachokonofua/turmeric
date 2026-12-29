package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/datasource/schema"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

// --- data.turmeric_project ---

type ProjectDataSource struct{ client *client.Client }

type ProjectDataModel struct {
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

func NewProjectDataSource() datasource.DataSource { return &ProjectDataSource{} }

func (d *ProjectDataSource) Metadata(_ context.Context, req datasource.MetadataRequest, resp *datasource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_project"
}

func dataSourceSettingsSchemaAttributes() map[string]schema.Attribute {
	return map[string]schema.Attribute{
		"timezone":                 schema.StringAttribute{Computed: true},
		"retention_days":           schema.Int64Attribute{Computed: true},
		"network_retention_days":   schema.Int64Attribute{Computed: true},
		"token_ttl_secs":           schema.Int64Attribute{Computed: true},
		"edge_config_max_age_secs": schema.Int64Attribute{Computed: true},
		"consent_mode":             schema.StringAttribute{Computed: true},
		"remote_config_version":    schema.Int64Attribute{Computed: true},
		"remote_config": schema.SingleNestedAttribute{
			Computed: true,
			Attributes: map[string]schema.Attribute{
				"autocapture":       schema.BoolAttribute{Computed: true},
				"canvas":            schema.BoolAttribute{Computed: true},
				"console":           schema.BoolAttribute{Computed: true},
				"errors":            schema.BoolAttribute{Computed: true},
				"flush_interval_ms": schema.Int64Attribute{Computed: true},
				"frustration":       schema.BoolAttribute{Computed: true},
				"mask_all_text":     schema.BoolAttribute{Computed: true},
				"navigation":        schema.BoolAttribute{Computed: true},
				"network":           schema.BoolAttribute{Computed: true},
				"network_bodies":    schema.BoolAttribute{Computed: true},
				"profiling":         schema.BoolAttribute{Computed: true},
				"replay":            schema.BoolAttribute{Computed: true},
				"sample_rate":       schema.Float64Attribute{Computed: true},
				"vitals":            schema.BoolAttribute{Computed: true},
			},
		},
		"max_events_per_day":             schema.Int64Attribute{Computed: true},
		"max_replay_bytes_per_day":       schema.Int64Attribute{Computed: true},
		"max_network_body_bytes_per_day": schema.Int64Attribute{Computed: true},
		"max_console_records_per_day":    schema.Int64Attribute{Computed: true},
		"max_concurrent_queries":         schema.Int64Attribute{Computed: true},
		"test_account_filters_json":      schema.StringAttribute{Computed: true},
	}
}

func (d *ProjectDataSource) Schema(_ context.Context, _ datasource.SchemaRequest, resp *datasource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Reads an existing Turmeric project by UUID.",
		Attributes: map[string]schema.Attribute{
			"id":            schema.StringAttribute{Required: true},
			"org_id":        schema.StringAttribute{Computed: true},
			"slug":          schema.StringAttribute{Computed: true},
			"name":          schema.StringAttribute{Computed: true},
			"ch_project_id": schema.StringAttribute{Computed: true},
			"origins": schema.SetAttribute{
				Computed:    true,
				ElementType: types.StringType,
			},
			"settings": schema.SingleNestedAttribute{
				Computed:   true,
				Attributes: dataSourceSettingsSchemaAttributes(),
			},
			"managed_by": schema.StringAttribute{Computed: true},
			"etag":       schema.StringAttribute{Computed: true},
		},
	}
}

func (d *ProjectDataSource) Configure(_ context.Context, req datasource.ConfigureRequest, _ *datasource.ConfigureResponse) {
	if req.ProviderData != nil {
		d.client = req.ProviderData.(*client.Client)
	}
}

func (d *ProjectDataSource) Read(ctx context.Context, req datasource.ReadRequest, resp *datasource.ReadResponse) {
	var state ProjectDataModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out projectDocumentResp
	etag, err := d.client.DoJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v1/projects/%s", state.ID.ValueString()), nil, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Read Project Data Source Failed", err.Error())
		return
	}
	originsSet, diags := types.SetValueFrom(ctx, types.StringType, out.Origins)
	resp.Diagnostics.Append(diags...)
	settingsObj, diags := settingsObjectFromResp(ctx, out.Settings, types.ObjectNull(settingsAttrTypes))
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	state.ID = types.StringValue(out.Project.ID)
	state.OrgID = types.StringValue(out.Project.OrgID)
	state.Slug = types.StringValue(out.Project.Slug)
	state.Name = types.StringValue(out.Project.Name)
	state.ChProjectID = types.StringValue(out.Project.ChProjectID)
	state.Origins = originsSet
	state.Settings = settingsObj
	state.ManagedBy = nullableString(out.Project.ManagedBy)
	state.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

// --- data.turmeric_event_schema ---

type EventSchemaDataSource struct{ client *client.Client }

type EventSchemaDataModel struct {
	ProjectID  types.String `tfsdk:"project_id"`
	SchemaJSON types.String `tfsdk:"schema_json"`
}

func NewEventSchemaDataSource() datasource.DataSource { return &EventSchemaDataSource{} }

func (d *EventSchemaDataSource) Metadata(_ context.Context, req datasource.MetadataRequest, resp *datasource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_event_schema"
}

func (d *EventSchemaDataSource) Schema(_ context.Context, _ datasource.SchemaRequest, resp *datasource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Discovers observed event names and counts for a Turmeric project via read-only SQL.",
		Attributes: map[string]schema.Attribute{
			"project_id":  schema.StringAttribute{Required: true},
			"schema_json": schema.StringAttribute{Computed: true},
		},
	}
}

func (d *EventSchemaDataSource) Configure(_ context.Context, req datasource.ConfigureRequest, _ *datasource.ConfigureResponse) {
	if req.ProviderData != nil {
		d.client = req.ProviderData.(*client.Client)
	}
}

func (d *EventSchemaDataSource) Read(ctx context.Context, req datasource.ReadRequest, resp *datasource.ReadResponse) {
	var state EventSchemaDataModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out json.RawMessage
	_, err := d.client.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/projects/%s/sql", state.ProjectID.ValueString()), map[string]any{
		"sql": "SELECT event, count() AS total FROM turmeric.events GROUP BY event ORDER BY total DESC LIMIT 200",
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Read Event Schema Failed", err.Error())
		return
	}
	state.SchemaJSON = types.StringValue(string(out))
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}
