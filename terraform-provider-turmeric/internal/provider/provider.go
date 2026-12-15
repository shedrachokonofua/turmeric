package provider

import (
	"context"
	"os"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/provider/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

var _ provider.Provider = (*TurmericProvider)(nil)

type TurmericProvider struct {
	version string
}

type TurmericProviderModel struct {
	Endpoint  types.String `tfsdk:"endpoint"`
	Token     types.String `tfsdk:"token"`
	ManagedBy types.String `tfsdk:"managed_by"`
}

func New(version string) func() provider.Provider {
	return func() provider.Provider {
		return &TurmericProvider{version: version}
	}
}

func (p *TurmericProvider) Metadata(_ context.Context, _ provider.MetadataRequest, resp *provider.MetadataResponse) {
	resp.TypeName = "turmeric"
	resp.Version = p.version
}

func (p *TurmericProvider) Schema(_ context.Context, _ provider.SchemaRequest, resp *provider.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "OpenTofu/Terraform provider for declarative Turmeric analytics & session intelligence management.",
		Attributes: map[string]schema.Attribute{
			"endpoint": schema.StringAttribute{
				Optional:    true,
				Description: "Base URL of the Turmeric API (or TURMERIC_ENDPOINT).",
			},
			"token": schema.StringAttribute{
				Optional:    true,
				Sensitive:   true,
				Description: "Bearer API token with org/project admin scope (or TURMERIC_TOKEN).",
			},
			"managed_by": schema.StringAttribute{
				Optional:    true,
				Description: "Ownership tag stamped on IaC-managed resources (defaults to 'opentofu').",
			},
		},
	}
}

func (p *TurmericProvider) Configure(ctx context.Context, req provider.ConfigureRequest, resp *provider.ConfigureResponse) {
	var cfg TurmericProviderModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &cfg)...)
	if resp.Diagnostics.HasError() {
		return
	}

	endpoint := os.Getenv("TURMERIC_ENDPOINT")
	if !cfg.Endpoint.IsNull() && !cfg.Endpoint.IsUnknown() && cfg.Endpoint.ValueString() != "" {
		endpoint = cfg.Endpoint.ValueString()
	}
	token := os.Getenv("TURMERIC_TOKEN")
	if !cfg.Token.IsNull() && !cfg.Token.IsUnknown() && cfg.Token.ValueString() != "" {
		token = cfg.Token.ValueString()
	}
	managedBy := "opentofu"
	if !cfg.ManagedBy.IsNull() && !cfg.ManagedBy.IsUnknown() && cfg.ManagedBy.ValueString() != "" {
		managedBy = cfg.ManagedBy.ValueString()
	}

	if endpoint == "" {
		resp.Diagnostics.AddError("Missing Turmeric Endpoint", "Set provider `endpoint` or environment variable `TURMERIC_ENDPOINT`.")
		return
	}
	if token == "" {
		resp.Diagnostics.AddError("Missing Turmeric Token", "Set provider `token` or environment variable `TURMERIC_TOKEN`.")
		return
	}

	c := client.New(endpoint, token, managedBy)
	resp.DataSourceData = c
	resp.ResourceData = c
}

func (p *TurmericProvider) Resources(_ context.Context) []func() resource.Resource {
	return []func() resource.Resource{
		NewProjectResource,
		NewDefinitionResource,
		NewMemberResource,
		NewApiTokenResource,
		NewEdgeCredentialResource,
		NewAlertResource,
		NewScannerResource, NewOTelExportResource,
	}
}

func (p *TurmericProvider) DataSources(_ context.Context) []func() datasource.DataSource {
	return []func() datasource.DataSource{
		NewProjectDataSource,
		NewEventSchemaDataSource,
	}
}
