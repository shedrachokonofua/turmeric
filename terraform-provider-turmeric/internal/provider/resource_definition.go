package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

var (
	_ resource.Resource                = (*DefinitionResource)(nil)
	_ resource.ResourceWithImportState = (*DefinitionResource)(nil)
)

var validDefinitionKinds = []string{
	"virtual-events",
	"property-rules",
	"lookup-tables",
	"endpoint-patterns",
}

type DefinitionResource struct {
	client *client.Client
}

type DefinitionModel struct {
	ID             types.String `tfsdk:"id"`
	ProjectID      types.String `tfsdk:"project_id"`
	Kind           types.String `tfsdk:"kind"`
	Name           types.String `tfsdk:"name"`
	DefinitionJSON types.String `tfsdk:"definition_json"`
	RowsJSON       types.String `tfsdk:"rows_json"`
	ManagedBy      types.String `tfsdk:"managed_by"`
	ETag           types.String `tfsdk:"etag"`
}

type definitionResp struct {
	ID         string          `json:"id"`
	ProjectID  string          `json:"project_id"`
	Kind       string          `json:"kind"`
	Name       string          `json:"name"`
	Definition json.RawMessage `json:"definition"`
	Rows       json.RawMessage `json:"rows"`
	Version    int64           `json:"version"`
	ManagedBy  *string         `json:"managed_by"`
}

func NewDefinitionResource() resource.Resource { return &DefinitionResource{} }

func (r *DefinitionResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_definition"
}

func (r *DefinitionResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a declarative Turmeric project definition (virtual-events, property-rules, lookup-tables, endpoint-patterns). Import ID format: <project_id>/<kind>/<name_or_id>.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				Computed:      true,
				PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
			},
			"project_id": schema.StringAttribute{
				Required:      true,
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"kind": schema.StringAttribute{
				Required:      true,
				Description:   "Definition kind: virtual-events, property-rules, lookup-tables, or endpoint-patterns.",
				Validators:    []validator.String{oneOfValidator{allowed: validDefinitionKinds}},
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"name": schema.StringAttribute{
				Required:      true,
				Description:   "Definition name (URL-encoded pattern for endpoint-patterns).",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"definition_json": schema.StringAttribute{
				Required:    true,
				Description: "JSON-encoded definition document matching spec/definition.schema.json.",
			},
			"rows_json": schema.StringAttribute{
				Optional:    true,
				Description: "Optional JSON object mapping lookup keys to typed FilterValue entries (only valid for lookup-tables).",
			},
			"managed_by": schema.StringAttribute{Computed: true},
			"etag":       schema.StringAttribute{Computed: true},
		},
	}
}

func (r *DefinitionResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func definitionPath(projectID, kind, name string) string {
	return fmt.Sprintf("/api/v1/projects/%s/definitions/%s/%s", url.PathEscape(projectID), url.PathEscape(kind), url.PathEscape(name))
}

func (r *DefinitionResource) upsert(ctx context.Context, plan *DefinitionModel, ifMatch string) error {
	var defObj map[string]any
	if err := json.Unmarshal([]byte(plan.DefinitionJSON.ValueString()), &defObj); err != nil {
		return fmt.Errorf("invalid definition_json (must be a JSON object): %w", err)
	}
	payload := map[string]any{
		"definition": defObj,
		"managed_by": r.client.ManagedBy,
	}
	if !plan.RowsJSON.IsNull() && !plan.RowsJSON.IsUnknown() && strings.TrimSpace(plan.RowsJSON.ValueString()) != "" {
		var rowsObj map[string]any
		if err := json.Unmarshal([]byte(plan.RowsJSON.ValueString()), &rowsObj); err != nil {
			return fmt.Errorf("invalid rows_json (must be a JSON object): %w", err)
		}
		payload["rows"] = rowsObj
	}
	var out definitionResp
	etag, err := r.client.DoJSON(ctx, http.MethodPut, definitionPath(plan.ProjectID.ValueString(), plan.Kind.ValueString(), plan.Name.ValueString()), payload, ifMatch, &out)
	if err != nil {
		return err
	}
	plan.ID = types.StringValue(out.ID)
	plan.ProjectID = types.StringValue(out.ProjectID)
	plan.Kind = types.StringValue(out.Kind)
	plan.Name = types.StringValue(out.Name)
	plan.ManagedBy = nullableString(out.ManagedBy)
	plan.ETag = types.StringValue(etag)
	return nil
}

func (r *DefinitionResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan DefinitionModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.upsert(ctx, &plan, ""); err != nil {
		resp.Diagnostics.AddError("Create Definition Failed", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *DefinitionResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state DefinitionModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out definitionResp
	etag, err := r.client.DoJSON(ctx, http.MethodGet, definitionPath(state.ProjectID.ValueString(), state.Kind.ValueString(), state.Name.ValueString()), nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Definition Failed", err.Error())
		return
	}
	state.ID = types.StringValue(out.ID)
	state.ProjectID = types.StringValue(out.ProjectID)
	state.Kind = types.StringValue(out.Kind)
	state.Name = types.StringValue(out.Name)
	if state.DefinitionJSON.IsNull() || state.DefinitionJSON.IsUnknown() || !jsonEqual([]byte(state.DefinitionJSON.ValueString()), out.Definition) {
		state.DefinitionJSON = types.StringValue(compactJSON(out.Definition))
	}
	rowsEmpty := len(out.Rows) == 0 || jsonEqual(out.Rows, []byte("{}"))
	if rowsEmpty {
		if !state.RowsJSON.IsNull() && !state.RowsJSON.IsUnknown() && !jsonEqual([]byte(state.RowsJSON.ValueString()), []byte("{}")) {
			state.RowsJSON = types.StringNull()
		}
	} else if state.RowsJSON.IsNull() || state.RowsJSON.IsUnknown() || !jsonEqual([]byte(state.RowsJSON.ValueString()), out.Rows) {
		state.RowsJSON = types.StringValue(compactJSON(out.Rows))
	}
	state.ManagedBy = nullableString(out.ManagedBy)
	state.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *DefinitionResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state DefinitionModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.upsert(ctx, &plan, state.ETag.ValueString()); err != nil {
		resp.Diagnostics.AddError("Update Definition Failed", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *DefinitionResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state DefinitionModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	path := definitionPath(state.ProjectID.ValueString(), state.Kind.ValueString(), state.Name.ValueString())
	etag := state.ETag.ValueString()
	if etag == "" {
		var err error
		etag, err = fetchETag(ctx, r.client, path)
		if errors.Is(err, client.ErrNotFound) {
			return
		}
		if err != nil {
			resp.Diagnostics.AddError("Delete Definition Failed", err.Error())
			return
		}
	}
	_, err := r.client.Do(ctx, http.MethodDelete, path, nil, etag)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Delete Definition Failed", err.Error())
	}
}

func (r *DefinitionResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	parts := strings.SplitN(strings.TrimSpace(req.ID), "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <project_id>/<kind>/<name_or_id>.")
		return
	}
	var state DefinitionModel
	state.ProjectID = types.StringValue(parts[0])
	state.Kind = types.StringValue(parts[1])
	state.Name = types.StringValue(parts[2])
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}
