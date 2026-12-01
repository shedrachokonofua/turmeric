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

// --- turmeric_member ---

type MemberResource struct{ client *client.Client }

type MemberModel struct {
	ID      types.String `tfsdk:"id"`
	OrgID   types.String `tfsdk:"org_id"`
	Subject types.String `tfsdk:"subject"`
	Role    types.String `tfsdk:"role"`
	ETag    types.String `tfsdk:"etag"`
}

func NewMemberResource() resource.Resource { return &MemberResource{} }

func (r *MemberResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_member"
}

func (r *MemberResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages an organization member and role.",
		Attributes: map[string]schema.Attribute{
			"id":      schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"org_id":  schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"subject": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"role":    schema.StringAttribute{Required: true},
			"etag":    schema.StringAttribute{Computed: true},
		},
	}
}

func (r *MemberResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func (r *MemberResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan MemberModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	}
	etag, err := r.client.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/orgs/%s/members", plan.OrgID.ValueString()), map[string]any{
		"subject":    plan.Subject.ValueString(),
		"role":       plan.Role.ValueString(),
		"managed_by": r.client.ManagedBy,
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Member Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *MemberResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state MemberModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		Role string `json:"role"`
	}
	etag, err := r.client.DoJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v1/orgs/%s/members/%s", state.OrgID.ValueString(), state.ID.ValueString()), nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Member Failed", err.Error())
		return
	}
	state.Role = types.StringValue(out.Role)
	state.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *MemberResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state MemberModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	etag, err := r.client.DoJSON(ctx, http.MethodPatch, fmt.Sprintf("/api/v1/orgs/%s/members/%s", plan.OrgID.ValueString(), state.ID.ValueString()), map[string]any{
		"role": plan.Role.ValueString(),
	}, state.ETag.ValueString(), nil)
	if err != nil {
		resp.Diagnostics.AddError("Update Member Failed", err.Error())
		return
	}
	plan.ID = state.ID
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *MemberResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state MemberModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodDelete, fmt.Sprintf("/api/v1/orgs/%s/members/%s", state.OrgID.ValueString(), state.ID.ValueString()), nil, state.ETag.ValueString())
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Delete Member Failed", err.Error())
	}
}

// --- turmeric_api_token ---

type ApiTokenResource struct{ client *client.Client }

type ApiTokenModel struct {
	ID     types.String `tfsdk:"id"`
	OrgID  types.String `tfsdk:"org_id"`
	Name   types.String `tfsdk:"name"`
	Scopes types.List   `tfsdk:"scopes"`
	Secret types.String `tfsdk:"secret"`
}

func NewApiTokenResource() resource.Resource { return &ApiTokenResource{} }

func (r *ApiTokenResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_api_token"
}

func (r *ApiTokenResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Creates and revokes scoped Turmeric API tokens (one-time secret returned on create).",
		Attributes: map[string]schema.Attribute{
			"id":     schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"org_id": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"name":   schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"scopes": schema.ListAttribute{Required: true, ElementType: types.StringType},
			"secret": schema.StringAttribute{Computed: true, Sensitive: true},
		},
	}
}

func (r *ApiTokenResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func (r *ApiTokenResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan ApiTokenModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var scopes []string
	resp.Diagnostics.Append(plan.Scopes.ElementsAs(ctx, &scopes, false)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/orgs/%s/api-tokens", plan.OrgID.ValueString()), map[string]any{
		"name":       plan.Name.ValueString(),
		"scopes":     scopes,
		"managed_by": r.client.ManagedBy,
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create API Token Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.Secret = types.StringValue(out.Token)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ApiTokenResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state ApiTokenModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodGet, fmt.Sprintf("/api/v1/orgs/%s/api-tokens/%s", state.OrgID.ValueString(), state.ID.ValueString()), nil, "")
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read API Token Failed", err.Error())
	}
}

func (r *ApiTokenResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state ApiTokenModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	plan.ID = state.ID
	plan.Secret = state.Secret
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ApiTokenResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state ApiTokenModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodDelete, fmt.Sprintf("/api/v1/orgs/%s/api-tokens/%s", state.OrgID.ValueString(), state.ID.ValueString()), nil, "")
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Revoke API Token Failed", err.Error())
	}
}

// --- turmeric_edge_credential ---

type EdgeCredentialResource struct{ client *client.Client }

type EdgeCredentialModel struct {
	ID        types.String `tfsdk:"id"`
	ProjectID types.String `tfsdk:"project_id"`
	Name      types.String `tfsdk:"name"`
	Secret    types.String `tfsdk:"secret"`
}

func NewEdgeCredentialResource() resource.Resource { return &EdgeCredentialResource{} }

func (r *EdgeCredentialResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_edge_credential"
}

func (r *EdgeCredentialResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a Caddy edge credential used to fetch signed project edge configs.",
		Attributes: map[string]schema.Attribute{
			"id":         schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"project_id": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"name":       schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"secret":     schema.StringAttribute{Computed: true, Sensitive: true},
		},
	}
}

func (r *EdgeCredentialResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func (r *EdgeCredentialResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan EdgeCredentialModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/projects/%s/edge-credentials", plan.ProjectID.ValueString()), map[string]any{
		"name":       plan.Name.ValueString(),
		"managed_by": r.client.ManagedBy,
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Edge Credential Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.Secret = types.StringValue(out.Secret)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *EdgeCredentialResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state EdgeCredentialModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodGet, fmt.Sprintf("/api/v1/projects/%s/edge-credentials/%s", state.ProjectID.ValueString(), state.ID.ValueString()), nil, "")
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Edge Credential Failed", err.Error())
	}
}

func (r *EdgeCredentialResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state EdgeCredentialModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	plan.ID = state.ID
	plan.Secret = state.Secret
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *EdgeCredentialResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state EdgeCredentialModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodDelete, fmt.Sprintf("/api/v1/projects/%s/edge-credentials/%s", state.ProjectID.ValueString(), state.ID.ValueString()), nil, "")
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Revoke Edge Credential Failed", err.Error())
	}
}
