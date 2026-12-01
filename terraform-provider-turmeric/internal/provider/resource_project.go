package provider

import (
	"context"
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

var _ resource.Resource = (*ProjectResource)(nil)

type ProjectResource struct {
	client *client.Client
}

type ProjectModel struct {
	ID          types.String `tfsdk:"id"`
	OrgID       types.String `tfsdk:"org_id"`
	Slug        types.String `tfsdk:"slug"`
	Name        types.String `tfsdk:"name"`
	ChProjectID types.String `tfsdk:"ch_project_id"`
	ETag        types.String `tfsdk:"etag"`
}

func NewProjectResource() resource.Resource { return &ProjectResource{} }

func (r *ProjectResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_project"
}

func (r *ProjectResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a Turmeric project under an organization.",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"org_id": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"slug": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"name":          schema.StringAttribute{Required: true},
			"ch_project_id": schema.StringAttribute{Computed: true},
			"etag":          schema.StringAttribute{Computed: true},
		},
	}
}

func (r *ProjectResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

type projectAPIResp struct {
	ID          string `json:"id"`
	OrgID       string `json:"org_id"`
	Slug        string `json:"slug"`
	Name        string `json:"name"`
	ChProjectID string `json:"ch_project_id"`
}

func (r *ProjectResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan ProjectModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	payload := map[string]any{
		"slug":       plan.Slug.ValueString(),
		"name":       plan.Name.ValueString(),
		"managed_by": r.client.ManagedBy,
	}
	var out projectAPIResp
	etag, err := r.client.DoJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/orgs/%s/projects/%s", plan.OrgID.ValueString(), plan.Slug.ValueString()), payload, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Project Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.ChProjectID = types.StringValue(out.ChProjectID)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ProjectResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state ProjectModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out projectAPIResp
	etag, err := r.client.DoJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v1/projects/%s", state.ID.ValueString()), nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Project Failed", err.Error())
		return
	}
	state.Name = types.StringValue(out.Name)
	state.Slug = types.StringValue(out.Slug)
	state.ChProjectID = types.StringValue(out.ChProjectID)
	state.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *ProjectResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state ProjectModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	payload := map[string]any{
		"slug":       plan.Slug.ValueString(),
		"name":       plan.Name.ValueString(),
		"managed_by": r.client.ManagedBy,
	}
	var out projectAPIResp
	etag, err := r.client.DoJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/orgs/%s/projects/%s", plan.OrgID.ValueString(), plan.Slug.ValueString()), payload, state.ETag.ValueString(), &out)
	if err != nil {
		resp.Diagnostics.AddError("Update Project Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.ChProjectID = types.StringValue(out.ChProjectID)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ProjectResource) Delete(_ context.Context, _ resource.DeleteRequest, _ *resource.DeleteResponse) {
	// Turmeric preserves project telemetry by default; removing from state releases IaC ownership.
}
