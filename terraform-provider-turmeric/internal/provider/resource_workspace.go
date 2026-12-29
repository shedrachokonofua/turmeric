package provider

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/booldefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/int64default"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringdefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/shedrachokonofua/turmeric/terraform-provider-turmeric/internal/client"
)

// --- turmeric_alert ---

var (
	_ resource.Resource                = (*AlertResource)(nil)
	_ resource.ResourceWithImportState = (*AlertResource)(nil)
)

type AlertResource struct{ client *client.Client }

type AlertModel struct {
	ID          types.String  `tfsdk:"id"`
	ProjectID   types.String  `tfsdk:"project_id"`
	Name        types.String  `tfsdk:"name"`
	Kind        types.String  `tfsdk:"kind"`
	Metric      types.String  `tfsdk:"metric"`
	Operator    types.String  `tfsdk:"operator"`
	Threshold   types.Float64 `tfsdk:"threshold"`
	WindowHours types.Int64   `tfsdk:"window_hours"`
	WebhookURL  types.String  `tfsdk:"webhook_url"`
	Enabled     types.Bool    `tfsdk:"enabled"`
}

func NewAlertResource() resource.Resource { return &AlertResource{} }

func (r *AlertResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_alert"
}

func (r *AlertResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a Turmeric threshold alert with historical simulation support. Import ID format: <project_id>/<alert_id>.",
		Attributes: map[string]schema.Attribute{
			"id":           schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"project_id":   schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"name":         schema.StringAttribute{Required: true},
			"kind":         schema.StringAttribute{Optional: true, Computed: true, Default: stringdefault.StaticString("metric_threshold"), PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"metric":       schema.StringAttribute{Required: true, Description: "error_count, avg_frustration, network_errors, or lcp_p75"},
			"operator":     schema.StringAttribute{Optional: true, Computed: true, Default: stringdefault.StaticString("gt")},
			"threshold":    schema.Float64Attribute{Required: true},
			"window_hours": schema.Int64Attribute{Optional: true, Computed: true, Default: int64default.StaticInt64(1)},
			"webhook_url":  schema.StringAttribute{Optional: true, Computed: true, Default: stringdefault.StaticString("")},
			"enabled":      schema.BoolAttribute{Optional: true, Computed: true, Default: booldefault.StaticBool(true)},
		},
	}
}

func (r *AlertResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func (r *AlertResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan AlertModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		ID   string `json:"id"`
		Kind string `json:"kind"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/projects/%s/alerts", plan.ProjectID.ValueString()), map[string]any{
		"name": plan.Name.ValueString(),
		"kind": plan.Kind.ValueString(),
		"config": map[string]any{
			"metric":       plan.Metric.ValueString(),
			"operator":     plan.Operator.ValueString(),
			"threshold":    plan.Threshold.ValueFloat64(),
			"window_hours": plan.WindowHours.ValueInt64(),
		},
		"webhook_url": plan.WebhookURL.ValueString(),
		"enabled":     plan.Enabled.ValueBool(),
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Alert Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	if out.Kind != "" {
		plan.Kind = types.StringValue(out.Kind)
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *AlertResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state AlertModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		Name   string `json:"name"`
		Kind   string `json:"kind"`
		Config struct {
			Metric      string  `json:"metric"`
			Operator    string  `json:"operator"`
			Threshold   float64 `json:"threshold"`
			WindowHours int64   `json:"window_hours"`
		} `json:"config"`
		WebhookURL string `json:"webhook_url"`
		Enabled    bool   `json:"enabled"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v1/projects/%s/alerts/%s", state.ProjectID.ValueString(), state.ID.ValueString()), nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Alert Failed", err.Error())
		return
	}
	state.Name = types.StringValue(out.Name)
	state.Kind = types.StringValue(out.Kind)
	state.Metric = types.StringValue(out.Config.Metric)
	state.Operator = types.StringValue(out.Config.Operator)
	state.Threshold = types.Float64Value(out.Config.Threshold)
	state.WindowHours = types.Int64Value(out.Config.WindowHours)
	state.WebhookURL = types.StringValue(out.WebhookURL)
	state.Enabled = types.BoolValue(out.Enabled)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *AlertResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state AlertModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.DoJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/projects/%s/alerts/%s", plan.ProjectID.ValueString(), state.ID.ValueString()), map[string]any{
		"name": plan.Name.ValueString(),
		"kind": plan.Kind.ValueString(),
		"config": map[string]any{
			"metric":       plan.Metric.ValueString(),
			"operator":     plan.Operator.ValueString(),
			"threshold":    plan.Threshold.ValueFloat64(),
			"window_hours": plan.WindowHours.ValueInt64(),
		},
		"webhook_url": plan.WebhookURL.ValueString(),
		"enabled":     plan.Enabled.ValueBool(),
	}, "", nil)
	if err != nil {
		resp.Diagnostics.AddError("Update Alert Failed", err.Error())
		return
	}
	plan.ID = state.ID
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *AlertResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state AlertModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodDelete, fmt.Sprintf("/api/v1/projects/%s/alerts/%s", state.ProjectID.ValueString(), state.ID.ValueString()), nil, "")
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Delete Alert Failed", err.Error())
	}
}

func (r *AlertResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	projectID, id, ok := strings.Cut(strings.TrimSpace(req.ID), "/")
	if !ok || projectID == "" || id == "" || strings.Contains(id, "/") {
		resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <project_id>/<alert_id>.")
		return
	}
	var state AlertModel
	state.ProjectID = types.StringValue(projectID)
	state.ID = types.StringValue(id)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

// --- turmeric_scanner ---

var (
	_ resource.Resource                = (*ScannerResource)(nil)
	_ resource.ResourceWithImportState = (*ScannerResource)(nil)
)

type ScannerResource struct{ client *client.Client }

type ScannerModel struct {
	ID        types.String `tfsdk:"id"`
	ProjectID types.String `tfsdk:"project_id"`
	Name      types.String `tfsdk:"name"`
	Kind      types.String `tfsdk:"kind"`
	Prompt    types.String `tfsdk:"prompt"`
	Executor  types.String `tfsdk:"executor"`
	Enabled   types.Bool   `tfsdk:"enabled"`
}

func NewScannerResource() resource.Resource { return &ScannerResource{} }

func (r *ScannerResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_scanner"
}

func (r *ScannerResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages a deterministic session scanner. Import ID format: <project_id>/<scanner_id>.",
		Attributes: map[string]schema.Attribute{
			"id":         schema.StringAttribute{Computed: true, PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()}},
			"project_id": schema.StringAttribute{Required: true, PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()}},
			"name":       schema.StringAttribute{Required: true},
			"kind":       schema.StringAttribute{Optional: true, Computed: true, Default: stringdefault.StaticString("frustration")},
			"prompt":     schema.StringAttribute{Required: true},
			"executor":   schema.StringAttribute{Optional: true, Computed: true, Default: stringdefault.StaticString("deterministic")},
			"enabled":    schema.BoolAttribute{Optional: true, Computed: true, Default: booldefault.StaticBool(true)},
		},
	}
}

func (r *ScannerResource) Configure(_ context.Context, req resource.ConfigureRequest, _ *resource.ConfigureResponse) {
	if req.ProviderData != nil {
		r.client = req.ProviderData.(*client.Client)
	}
}

func (r *ScannerResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan ScannerModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if !slices.Contains(scannerKinds, plan.Kind.ValueString()) || plan.Executor.ValueString() != "deterministic" {
		resp.Diagnostics.AddError("Unsupported scanner", fmt.Sprintf("Use deterministic execution with one of %v", scannerKinds))
		return
	}
	var out struct {
		ID string `json:"id"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/api/v1/projects/%s/ai/scanners", plan.ProjectID.ValueString()), map[string]any{
		"name":     plan.Name.ValueString(),
		"kind":     plan.Kind.ValueString(),
		"prompt":   plan.Prompt.ValueString(),
		"executor": plan.Executor.ValueString(),
		"enabled":  plan.Enabled.ValueBool(),
	}, "", &out)
	if err != nil {
		resp.Diagnostics.AddError("Create Scanner Failed", err.Error())
		return
	}
	plan.ID = types.StringValue(out.ID)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ScannerResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state ScannerModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	var out struct {
		Name     string `json:"name"`
		Kind     string `json:"kind"`
		Prompt   string `json:"prompt"`
		Executor string `json:"executor"`
		Enabled  bool   `json:"enabled"`
	}
	_, err := r.client.DoJSON(ctx, http.MethodGet, fmt.Sprintf("/api/v1/projects/%s/ai/scanners/%s", state.ProjectID.ValueString(), state.ID.ValueString()), nil, "", &out)
	if errors.Is(err, client.ErrNotFound) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		resp.Diagnostics.AddError("Read Scanner Failed", err.Error())
		return
	}
	state.Name = types.StringValue(out.Name)
	state.Kind = types.StringValue(out.Kind)
	state.Prompt = types.StringValue(out.Prompt)
	state.Executor = types.StringValue(out.Executor)
	state.Enabled = types.BoolValue(out.Enabled)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *ScannerResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, state ScannerModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if !slices.Contains(scannerKinds, plan.Kind.ValueString()) || plan.Executor.ValueString() != "deterministic" {
		resp.Diagnostics.AddError("Unsupported scanner", fmt.Sprintf("Use deterministic execution with one of %v", scannerKinds))
		return
	}
	_, err := r.client.DoJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/projects/%s/ai/scanners/%s", plan.ProjectID.ValueString(), state.ID.ValueString()), map[string]any{
		"name":     plan.Name.ValueString(),
		"kind":     plan.Kind.ValueString(),
		"prompt":   plan.Prompt.ValueString(),
		"executor": plan.Executor.ValueString(),
		"enabled":  plan.Enabled.ValueBool(),
	}, "", nil)
	if err != nil {
		resp.Diagnostics.AddError("Update Scanner Failed", err.Error())
		return
	}
	plan.ID = state.ID
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *ScannerResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state ScannerModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Do(ctx, http.MethodDelete, fmt.Sprintf("/api/v1/projects/%s/ai/scanners/%s", state.ProjectID.ValueString(), state.ID.ValueString()), nil, "")
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		resp.Diagnostics.AddError("Delete Scanner Failed", err.Error())
	}
}

func (r *ScannerResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	projectID, id, ok := strings.Cut(strings.TrimSpace(req.ID), "/")
	if !ok || projectID == "" || id == "" || strings.Contains(id, "/") {
		resp.Diagnostics.AddError("Invalid Import ID", "Import ID must be <project_id>/<scanner_id>.")
		return
	}
	var state ScannerModel
	state.ProjectID = types.StringValue(projectID)
	state.ID = types.StringValue(id)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}
