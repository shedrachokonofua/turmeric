package provider

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/setplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

// --- turmeric_member ---

var (
	_ resource.Resource                = (*MemberResource)(nil)
	_ resource.ResourceWithImportState = (*MemberResource)(nil)
)

type MemberResource struct{ client *client.Client }

type MemberModel struct {
	ID        types.String `tfsdk:"id"`
	OrgID     types.String `tfsdk:"org_id"`
	UserID    types.String `tfsdk:"user_id"`
	Email     types.String `tfsdk:"email"`
	Role      types.String `tfsdk:"role"`
	ManagedBy types.String `tfsdk:"managed_by"`
	ETag      types.String `tfsdk:"etag"`
}

type memberResp struct {
	ID        string  `json:"id"`
	Org       string  `json:"org"`
	UserID    string  `json:"user_id"`
	Email     string  `json:"email"`
	Role      string  `json:"role"`
	Version   int64   `json:"version"`
	ManagedBy *string `json:"managed_by"`
}

func NewMemberResource() resource.Resource { return &MemberResource{} }

func (r *MemberResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_member"
}

func (r *MemberResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages an organization member and role. Import ID format: <org_id>/<member_id_or_user_id>.",
		Attributes: map[string]schema.Attribute{
			"id":         schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"org_id":     schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"user_id":    schema.StringAttribute{Required: true, Description: "External IdP user subject/id.", PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"email":      schema.StringAttribute{Required: true},
			"role":       schema.StringAttribute{Required: true, Validators: []validator.String{oneOfValidator{allowed: []string{"viewer", "member", "admin", "owner"}}}},
			"managed_by": schema.StringAttribute{Computed: true},
			"etag":       schema.StringAttribute{Computed: true},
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
	var out memberResp
	path := fmt.Sprintf("/api/v1/orgs/%s/members/%s", url.PathEscape(plan.OrgID.ValueString()), url.PathEscape(plan.UserID.ValueString()))
	etag, err := r.client.DoJSON(ctx, http.MethodPut, path, map[string]any{
		"user_id":    plan.UserID.ValueString(),
		"email":      plan.Email.ValueString(),
		"role":       plan.Role.ValueString(),
		"managed_by": r.client.ManagedBy,
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Member Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.OrgID = types.StringValue(out.Org)
	plan.UserID = types.StringValue(out.UserID)
	plan.Email = types.StringValue(out.Email)
	plan.Role = types.StringValue(out.Role)
	plan.ManagedBy = nullableString(out.ManagedBy)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *MemberResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state MemberModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	ref := state.ID.ValueString()
	if ref == "" {
		ref = state.UserID.ValueString()
	}
	var out memberResp
	path := fmt.Sprintf("/api/v1/orgs/%s/members/%s", url.PathEscape(state.OrgID.ValueString()), url.PathEscape(ref))
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Member Failed", err.Error())
		return
	}
	state.ID = types.StringValue(out.ID)
	state.OrgID = types.StringValue(out.Org)
	state.UserID = types.StringValue(out.UserID)
	state.Email = types.StringValue(out.Email)
	state.Role = types.StringValue(out.Role)
	state.ManagedBy = nullableString(out.ManagedBy)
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
	var out memberResp
	path := fmt.Sprintf("/api/v1/orgs/%s/members/%s", url.PathEscape(state.OrgID.ValueString()), url.PathEscape(state.ID.ValueString()))
	etag, err := r.client.DoJSON(ctx, http.MethodPut, path, map[string]any{
		"user_id":    plan.UserID.ValueString(),
		"email":      plan.Email.ValueString(),
		"role":       plan.Role.ValueString(),
		"managed_by": r.client.ManagedBy,
	}, state.ETag.ValueString(), &out)
	if err != nil {
		resp.Diagnostics.AddError("Update Member Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.OrgID = types.StringValue(out.Org)
	plan.UserID = types.StringValue(out.UserID)
	plan.Email = types.StringValue(out.Email)
	plan.Role = types.StringValue(out.Role)
	plan.ManagedBy = nullableString(out.ManagedBy)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *MemberResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state MemberModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	path := fmt.Sprintf("/api/v1/orgs/%s/members/%s", url.PathEscape(state.OrgID.ValueString()), url.PathEscape(state.ID.ValueString()))
	etag := state.ETag.ValueString()
	if etag == "" {
		var err error
		etag, err = fetchETag(ctx, r.client, path)
		if errors.Is(err, client.ErrNotFound) {
			return
		}
		if err != nil {
			resp.Diagnostics.AddError("Delete Member Failed", err.Error())
			return
		}
	}
	_, err := r.client.Do(ctx, http.MethodDelete, path, nil, etag)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Delete Member Failed", err.Error())
	}
}

func (r *MemberResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	orgID, ref, ok := strings.Cut(strings.TrimSpace(req.ID), "/")
	if !ok || orgID == "" || ref == "" || strings.Contains(ref, "/") {
		resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <org_id>/<member_id_or_user_id>.")
		return
	}
	var state MemberModel
	state.OrgID = types.StringValue(orgID)
	state.ID = types.StringValue(ref)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

// --- turmeric_api_token ---

var (
	_ resource.Resource                = (*ApiTokenResource)(nil)
	_ resource.ResourceWithImportState = (*ApiTokenResource)(nil)
)

type ApiTokenResource struct{ client *client.Client }

type ApiTokenModel struct {
	ID        types.String `tfsdk:"id"`
	OrgID     types.String `tfsdk:"org_id"`
	ActorType types.String `tfsdk:"actor_type"`
	ActorID   types.String `tfsdk:"actor_id"`
	Scopes    types.Set    `tfsdk:"scopes"`
	ProjectID types.String `tfsdk:"project_id"`
	MinRole   types.String `tfsdk:"min_role"`
	ExpiresAt types.String `tfsdk:"expires_at"`
	Prefix    types.String `tfsdk:"prefix"`
	Secret    types.String `tfsdk:"secret"`
	ManagedBy types.String `tfsdk:"managed_by"`
	ETag      types.String `tfsdk:"etag"`
}

type apiTokenResp struct {
	ID     string `json:"id"`
	Prefix string `json:"prefix"`
	Org    string `json:"org"`
	Actor  struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	} `json:"actor"`
	Project   *string  `json:"project"`
	Scopes    []string `json:"scopes"`
	MinRole   string   `json:"min_role"`
	ExpiresAt *string  `json:"expires_at"`
	RevokedAt *string  `json:"revoked_at"`
	Version   int64    `json:"version"`
	ManagedBy *string  `json:"managed_by"`
	Plaintext string   `json:"plaintext"`
}

func NewApiTokenResource() resource.Resource { return &ApiTokenResource{} }

func (r *ApiTokenResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_api_token"
}

func (r *ApiTokenResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Creates and revokes scoped Turmeric API tokens (one-time plaintext secret returned on create). Import ID format: <org_id>/<token_id>; imported tokens have an empty secret.",
		Attributes: map[string]schema.Attribute{
			"id":         schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"org_id":     schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"actor_type": schema.StringAttribute{Required: true, Validators: []validator.String{oneOfValidator{allowed: []string{"member", "service_account", "platform"}}}, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"actor_id":   schema.StringAttribute{Required: true, Description: "Member/service-account UUID, or 'bootstrap' for platform.", PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"scopes":     schema.SetAttribute{Required: true, ElementType: types.StringType, PlanModifiers: []planmodifier.Set{setplanmodifier.RequiresReplace()}},
			"project_id": schema.StringAttribute{Optional: true, Description: "Optional project UUID to pin this token to.", PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"min_role":   schema.StringAttribute{Required: true, Validators: []validator.String{oneOfValidator{allowed: []string{"viewer", "member", "admin", "owner"}}}, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"expires_at": schema.StringAttribute{Optional: true, Description: "Optional RFC 3339 expiration timestamp.", PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"prefix":     schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"secret":     schema.StringAttribute{Computed: true, Sensitive: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"managed_by": schema.StringAttribute{Computed: true},
			"etag":       schema.StringAttribute{Computed: true},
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
	sort.Strings(scopes)
	id, err := newUUID()
	if err != nil {
		resp.Diagnostics.AddError("Create API Token Failed", err.Error())
		return
	}
	var project any
	if !plan.ProjectID.IsNull() && !plan.ProjectID.IsUnknown() && plan.ProjectID.ValueString() != "" {
		project = plan.ProjectID.ValueString()
	}
	var expiresAt any
	if !plan.ExpiresAt.IsNull() && !plan.ExpiresAt.IsUnknown() && plan.ExpiresAt.ValueString() != "" {
		expiresAt = plan.ExpiresAt.ValueString()
	}
	var out apiTokenResp
	path := fmt.Sprintf("/api/v1/orgs/%s/api-tokens/%s", url.PathEscape(plan.OrgID.ValueString()), id)
	etag, err := r.client.DoJSON(ctx, http.MethodPut, path, map[string]any{
		"actor": map[string]any{
			"type": plan.ActorType.ValueString(),
			"id":   plan.ActorID.ValueString(),
		},
		"scopes":     scopes,
		"project":    project,
		"min_role":   plan.MinRole.ValueString(),
		"expires_at": expiresAt,
		"managed_by": r.client.ManagedBy,
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create API Token Failed", err.Error())
		return
	}
	scopesSet, diags := types.SetValueFrom(ctx, types.StringType, out.Scopes)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.OrgID = types.StringValue(out.Org)
	plan.ActorType = types.StringValue(out.Actor.Type)
	plan.ActorID = types.StringValue(out.Actor.ID)
	plan.Scopes = scopesSet
	plan.ProjectID = nullableString(out.Project)
	plan.MinRole = types.StringValue(out.MinRole)
	plan.ExpiresAt = nullableString(out.ExpiresAt)
	plan.Prefix = types.StringValue(out.Prefix)
	plan.Secret = types.StringValue(out.Plaintext)
	plan.ManagedBy = nullableString(out.ManagedBy)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ApiTokenResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state ApiTokenModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out apiTokenResp
	path := fmt.Sprintf("/api/v1/orgs/%s/api-tokens/%s", url.PathEscape(state.OrgID.ValueString()), url.PathEscape(state.ID.ValueString()))
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read API Token Failed", err.Error())
		return
	}
	if out.RevokedAt != nil {
		resp.State.RemoveResource(ctx)
		return
	}
	scopesSet, diags := types.SetValueFrom(ctx, types.StringType, out.Scopes)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	state.ID = types.StringValue(out.ID)
	state.OrgID = types.StringValue(out.Org)
	state.ActorType = types.StringValue(out.Actor.Type)
	state.ActorID = types.StringValue(out.Actor.ID)
	state.Scopes = scopesSet
	state.ProjectID = nullableString(out.Project)
	state.MinRole = types.StringValue(out.MinRole)
	state.ExpiresAt = nullableString(out.ExpiresAt)
	state.Prefix = types.StringValue(out.Prefix)
	state.ManagedBy = nullableString(out.ManagedBy)
	state.ETag = types.StringValue(etag)
	// Preserve state.Secret: the server never returns plaintext after creation.
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *ApiTokenResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state ApiTokenModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	plan.ID = state.ID
	plan.Prefix = state.Prefix
	plan.Secret = state.Secret
	plan.ManagedBy = state.ManagedBy
	plan.ETag = state.ETag
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ApiTokenResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state ApiTokenModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	path := fmt.Sprintf("/api/v1/orgs/%s/api-tokens/%s", url.PathEscape(state.OrgID.ValueString()), url.PathEscape(state.ID.ValueString()))
	var current apiTokenResp
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &current)
	if errors.Is(err, client.ErrNotFound) {
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Revoke API Token Failed", err.Error())
		return
	}
	if current.RevokedAt != nil {
		return
	}
	_, err = r.client.Do(ctx, http.MethodDelete, path, nil, etag)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Revoke API Token Failed", err.Error())
	}
}

func (r *ApiTokenResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	orgID, id, ok := strings.Cut(strings.TrimSpace(req.ID), "/")
	if !ok || orgID == "" || id == "" || strings.Contains(id, "/") {
		resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <org_id>/<token_id>.")
		return
	}
	var state ApiTokenModel
	state.OrgID = types.StringValue(orgID)
	state.ID = types.StringValue(id)
	state.Scopes = types.SetNull(types.StringType)
	state.Secret = types.StringValue("")
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

// --- turmeric_edge_credential ---

var (
	_ resource.Resource                = (*EdgeCredentialResource)(nil)
	_ resource.ResourceWithImportState = (*EdgeCredentialResource)(nil)
)

type EdgeCredentialResource struct{ client *client.Client }

type EdgeCredentialModel struct {
	ID        types.String `tfsdk:"id"`
	ProjectID types.String `tfsdk:"project_id"`
	Name      types.String `tfsdk:"name"`
	Secret    types.String `tfsdk:"secret"`
	CreatedAt types.String `tfsdk:"created_at"`
	ManagedBy types.String `tfsdk:"managed_by"`
	ETag      types.String `tfsdk:"etag"`
}

type edgeCredentialResp struct {
	ID        string  `json:"id"`
	ProjectID string  `json:"project_id"`
	Name      string  `json:"name"`
	CreatedAt string  `json:"created_at"`
	RevokedAt *string `json:"revoked_at"`
	Version   int64   `json:"version"`
	ManagedBy *string `json:"managed_by"`
	Secret    string  `json:"secret"`
}

func NewEdgeCredentialResource() resource.Resource { return &EdgeCredentialResource{} }

func (r *EdgeCredentialResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_edge_credential"
}

func (r *EdgeCredentialResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages an edge credential used to fetch signed project edge configs. Import ID format: <project_id>/<credential_id>; imported credentials have an empty secret.",
		Attributes: map[string]schema.Attribute{
			"id":         schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"project_id": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"name":       schema.StringAttribute{Required: true},
			"secret":     schema.StringAttribute{Computed: true, Sensitive: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"created_at": schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"managed_by": schema.StringAttribute{Computed: true},
			"etag":       schema.StringAttribute{Computed: true},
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
	id, err := newUUID()
	if err != nil {
		resp.Diagnostics.AddError("Create Edge Credential Failed", err.Error())
		return
	}
	var out edgeCredentialResp
	path := fmt.Sprintf("/api/v1/projects/%s/edge-credentials/%s", url.PathEscape(plan.ProjectID.ValueString()), id)
	etag, err := r.client.DoJSON(ctx, http.MethodPut, path, map[string]any{
		"name":       plan.Name.ValueString(),
		"managed_by": r.client.ManagedBy,
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Edge Credential Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.ProjectID = types.StringValue(out.ProjectID)
	plan.Name = types.StringValue(out.Name)
	plan.Secret = types.StringValue(out.Secret)
	plan.CreatedAt = types.StringValue(out.CreatedAt)
	plan.ManagedBy = nullableString(out.ManagedBy)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *EdgeCredentialResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state EdgeCredentialModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out edgeCredentialResp
	path := fmt.Sprintf("/api/v1/projects/%s/edge-credentials/%s", url.PathEscape(state.ProjectID.ValueString()), url.PathEscape(state.ID.ValueString()))
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Edge Credential Failed", err.Error())
		return
	}
	if out.RevokedAt != nil {
		resp.State.RemoveResource(ctx)
		return
	}
	state.ID = types.StringValue(out.ID)
	state.ProjectID = types.StringValue(out.ProjectID)
	state.Name = types.StringValue(out.Name)
	state.CreatedAt = types.StringValue(out.CreatedAt)
	state.ManagedBy = nullableString(out.ManagedBy)
	state.ETag = types.StringValue(etag)
	// Preserve state.Secret: the server never returns the secret after creation.
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *EdgeCredentialResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state EdgeCredentialModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out edgeCredentialResp
	path := fmt.Sprintf("/api/v1/projects/%s/edge-credentials/%s", url.PathEscape(state.ProjectID.ValueString()), url.PathEscape(state.ID.ValueString()))
	etag, err := r.client.DoJSON(ctx, http.MethodPut, path, map[string]any{
		"name":       plan.Name.ValueString(),
		"managed_by": r.client.ManagedBy,
	}, state.ETag.ValueString(), &out)
	if err != nil {
		resp.Diagnostics.AddError("Update Edge Credential Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	plan.ProjectID = types.StringValue(out.ProjectID)
	plan.Name = types.StringValue(out.Name)
	plan.Secret = state.Secret
	plan.CreatedAt = types.StringValue(out.CreatedAt)
	plan.ManagedBy = nullableString(out.ManagedBy)
	plan.ETag = types.StringValue(etag)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *EdgeCredentialResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state EdgeCredentialModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	path := fmt.Sprintf("/api/v1/projects/%s/edge-credentials/%s", url.PathEscape(state.ProjectID.ValueString()), url.PathEscape(state.ID.ValueString()))
	var current edgeCredentialResp
	etag, err := r.client.DoJSON(ctx, http.MethodGet, path, nil, "", &current)
	if errors.Is(err, client.ErrNotFound) {
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Revoke Edge Credential Failed", err.Error())
		return
	}
	if current.RevokedAt != nil {
		return
	}
	_, err = r.client.Do(ctx, http.MethodDelete, path, nil, etag)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Revoke Edge Credential Failed", err.Error())
	}
}

func (r *EdgeCredentialResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	projectID, id, ok := strings.Cut(strings.TrimSpace(req.ID), "/")
	if !ok || projectID == "" || id == "" || strings.Contains(id, "/") {
		resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <project_id>/<credential_id>.")
		return
	}
	var state EdgeCredentialModel
	state.ProjectID = types.StringValue(projectID)
	state.ID = types.StringValue(id)
	state.Secret = types.StringValue("")
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}
