package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

var _ resource.Resource = (*DefinitionResource)(nil)

type DefinitionResource struct {
	client *client.Client
}

type DefinitionModel struct {
	ID        types.String `tfsdk:"id"`
	ProjectID types.String `tfsdk:"project_id"`
	Kind      types.String `tfsdk:"kind"`
	Name      types.String `tfsdk:"name"`
	SpecJSON  types.String `tfsdk:"spec_json"`
	ETag      types.String `tfsdk:"etag"`
}

func NewDefinitionResource() resource.Resource { return &DefinitionResource{} }

func (r *DefinitionResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_definition"
}

func (r *DefinitionResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages any declarative Turmeric project definition (virtual_event, property_rule, lookup_table, endpoint_pattern, ingestion_filter, redaction_rule, consent_policy, sdk_config, retention_policy, quota, access_policy).",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{Computed: true},
			"project_id": schema.StringAttribute{
				Required:      true,
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"kind": schema.StringAttribute{
				Required:      true,
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"name": schema.StringAttribute{
				Required:      true,
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"spec_json": schema.StringAttribute{
				Required:    true,
				Description: "JSON-encoded specification body for the definition kind.",
			},
			"etag": schema.StringAttribute{Computed: true},
		},
	}
}

func (r *DefinitionResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func (r *DefinitionResource) upsert(ctx context.Context, plan *DefinitionModel, ifMatch string) error {
	var specObj any
	if err := json.Unmarshal([]byte(plan.SpecJSON.ValueString()), &specObj); err != nil {
		return fmt.Errorf("invalid spec_json: %w", err)
	}
	payload := map[string]any{
		"spec":       specObj,
		"managed_by": r.client.ManagedBy,
	}
	path := fmt.Sprintf("/api/v1/projects/%s/definitions/%s/%s", plan.ProjectID.ValueString(), plan.Kind.ValueString(), plan.Name.ValueString())
	etag, err := r.client.DoJSON(ctx, http.MethodPut, path, payload, ifMatch, nil)
	if err != nil {
		return err
	}
	plan.ID = types.StringValue(fmt.Sprintf("%s/%s/%s", plan.ProjectID.ValueString(), plan.Kind.ValueString(), plan.Name.ValueString()))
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
	var out struct {
		Spec json.RawMessage `json:"spec"`
	}
	path := fmt.Sprintf("/api/v1/projects/%s/definitions/%s/%s", state.ProjectID.ValueString(), state.Kind.ValueString(), state.Name.ValueString())
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Definition Failed", err.Error())
		return
	}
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
	path := fmt.Sprintf("/api/v1/projects/%s/definitions/%s/%s", state.ProjectID.ValueString(), state.Kind.ValueString(), state.Name.ValueString())
	_, err := r.client.Do(ctx, http.MethodDelete, path, nil, state.ETag.ValueString())
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Delete Definition Failed", err.Error())
	}
}
