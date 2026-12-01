package provider

import (
	"context"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/provider"
)

func TestProviderRegistersResourcesAndDataSources(t *testing.T) {
	p := New("test")()

	var metaResp provider.MetadataResponse
	p.Metadata(context.Background(), provider.MetadataRequest{}, &metaResp)
	if metaResp.TypeName != "turmeric" {
		t.Fatalf("expected type name turmeric, got %q", metaResp.TypeName)
	}

	var schemaResp provider.SchemaResponse
	p.Schema(context.Background(), provider.SchemaRequest{}, &schemaResp)
	if schemaResp.Diagnostics.HasError() {
		t.Fatalf("provider schema diagnostics: %v", schemaResp.Diagnostics)
	}

	resources := p.Resources(context.Background())
	if len(resources) != 7 {
		t.Fatalf("expected 7 resources, got %d", len(resources))
	}

	dataSources := p.DataSources(context.Background())
	if len(dataSources) != 2 {
		t.Fatalf("expected 2 data sources, got %d", len(dataSources))
	}
}
