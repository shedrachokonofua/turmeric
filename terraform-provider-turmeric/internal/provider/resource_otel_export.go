package provider

import (
	"context"
	"errors"
	"net/http"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

var (
	_ resource.Resource                = (*OTelExportResource)(nil)
	_ resource.ResourceWithImportState = (*OTelExportResource)(nil)
)

type OTelExportResource struct{ client *client.Client }
type OTelModel struct {
	ProjectID   types.String `tfsdk:"project_id"`
	Enabled     types.Bool   `tfsdk:"enabled"`
	Name        types.String `tfsdk:"service_name"`
	Namespace   types.String `tfsdk:"service_namespace"`
	Environment types.String `tfsdk:"deployment_environment"`
}

func NewOTelExportResource() resource.Resource { return &OTelExportResource{} }
func (r *OTelExportResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_otel_export"
}
func (r *OTelExportResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}
func (r *OTelExportResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Configures per-project OTel UX metric export. Import ID format: <project_id>.",
		Attributes: map[string]schema.Attribute{
			"project_id":             schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"enabled":                schema.BoolAttribute{Required: true},
			"service_name":           schema.StringAttribute{Required: true},
			"service_namespace":      schema.StringAttribute{Required: true},
			"deployment_environment": schema.StringAttribute{Required: true},
		},
	}
}
func (m OTelModel) path() string {
	return "/api/v1/projects/" + m.ProjectID.ValueString() + "/otel-export"
}
func (r *OTelExportResource) put(ctx context.Context, m OTelModel) error {
	_, err := r.client.DoJSON(ctx, http.MethodPut, m.path(), map[string]any{"enabled": m.Enabled.ValueBool(), "service_name": m.Name.ValueString(), "service_namespace": m.Namespace.ValueString(), "deployment_environment": m.Environment.ValueString()}, "", nil)
	return err
}
func (r *OTelExportResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var m OTelModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.put(ctx, m); err != nil {
		resp.Diagnostics.AddError("Configure OTel export", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &m)...)
}
func (r *OTelExportResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var m OTelModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.put(ctx, m); err != nil {
		resp.Diagnostics.AddError("Configure OTel export", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &m)...)
}
func (r *OTelExportResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var m OTelModel
	resp.Diagnostics.Append(req.State.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		Enabled     bool   `json:"enabled"`
		Name        string `json:"service_name"`
		Namespace   string `json:"service_namespace"`
		Environment string `json:"deployment_environment"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodGet, m.path(), nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read OTel settings", err.Error())
		return
	}
	if out.Name == "" {
		resp.State.RemoveResource(ctx)
		return
	}
	m.Enabled = types.BoolValue(out.Enabled)
	m.Name = types.StringValue(out.Name)
	m.Namespace = types.StringValue(out.Namespace)
	m.Environment = types.StringValue(out.Environment)
	resp.Diagnostics.Append(resp.State.Set(ctx, &m)...)
}
func (r *OTelExportResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var m OTelModel
	resp.Diagnostics.Append(req.State.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	m.Enabled = types.BoolValue(false)
	if err := r.put(ctx, m); err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Configure OTel export", err.Error())
	}
}
func (r *OTelExportResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	resource.ImportStatePassthroughID(ctx, path.Root("project_id"), req, resp)
}
