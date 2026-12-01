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
}

func NewProjectDataSource() datasource.DataSource { return &ProjectDataSource{} }

func (d *ProjectDataSource) Metadata(_ context.Context, req datasource.MetadataRequest, resp *datasource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_project"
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
	var out projectAPIResp
	_, err := d.client.DoJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v1/projects/%s", state.ID.ValueString()), nil, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Read Project Data Source Failed", err.Error())
		return
	}
	state.OrgID = types.StringValue(out.OrgID)
	state.Slug = types.StringValue(out.Slug)
	state.Name = types.StringValue(out.Name)
	state.ChProjectID = types.StringValue(out.ChProjectID)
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
