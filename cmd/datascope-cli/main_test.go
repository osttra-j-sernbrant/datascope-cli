package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"datascope-cli/pkg/datascope"

	"github.com/urfave/cli/v3"
)

func TestParseIdentifier(t *testing.T) {
	tests := []struct {
		name           string
		arg            string
		wantIdentifier string
		wantType       string
		wantSource     string
	}{
		{
			name:           "default type",
			arg:            "AAPL.O",
			wantIdentifier: "AAPL.O",
			wantType:       "Ric",
			wantSource:     "",
		},
		{
			name:           "explicit type",
			arg:            "Cusip:037833100",
			wantIdentifier: "037833100",
			wantType:       "Cusip",
			wantSource:     "",
		},
		{
			name:           "type and source",
			arg:            "Cusip:037833100:NYS",
			wantIdentifier: "037833100",
			wantType:       "Cusip",
			wantSource:     "NYS",
		},
		{
			name:           "empty arg",
			arg:            "",
			wantIdentifier: "",
			wantType:       "Ric",
			wantSource:     "",
		},
		{
			name:           "multiple colons (joined in source)",
			arg:            "isin:ID:Source:Extra",
			wantIdentifier: "ID",
			wantType:       "Isin",
			wantSource:     "Source:Extra",
		},
		{
			name:           "case insensitive type",
			arg:            "isin:US0378331005",
			wantIdentifier: "US0378331005",
			wantType:       "Isin",
			wantSource:     "",
		},
		{
			name:           "uppercase type",
			arg:            "ISIN:US0378331005",
			wantIdentifier: "US0378331005",
			wantType:       "Isin",
			wantSource:     "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := datascope.ParseIdentifier(tt.arg)
			if id.Identifier != tt.wantIdentifier {
				t.Errorf("datascope.ParseIdentifier() gotIdentifier = %v, want %v", id.Identifier, tt.wantIdentifier)
			}
			if id.IdentifierType != tt.wantType {
				t.Errorf("datascope.ParseIdentifier() gotType = %v, want %v", id.IdentifierType, tt.wantType)
			}
			if id.Source != tt.wantSource {
				t.Errorf("datascope.ParseIdentifier() gotSource = %v, want %v", id.Source, tt.wantSource)
			}
		})
	}
}

func TestEnvFile(t *testing.T) {
	t.Run("loads env vars from file without overloading existing vars", func(t *testing.T) {
		tmpDir := t.TempDir()
		envPath := filepath.Join(tmpDir, ".test.env")
		content := "DATASCOPE_USERNAME=file_user\nDATASCOPE_PASSWORD=file_pass\nEXTRA_VAR=from_file\n"
		if err := os.WriteFile(envPath, []byte(content), 0600); err != nil {
			t.Fatalf("failed to write test env file: %v", err)
		}

		origPass, hadPass := os.LookupEnv("DATASCOPE_PASSWORD")
		origExtra, hadExtra := os.LookupEnv("EXTRA_VAR")
		t.Cleanup(func() {
			if hadPass {
				os.Setenv("DATASCOPE_PASSWORD", origPass)
			} else {
				os.Unsetenv("DATASCOPE_PASSWORD")
			}
			if hadExtra {
				os.Setenv("EXTRA_VAR", origExtra)
			} else {
				os.Unsetenv("EXTRA_VAR")
			}
		})

		t.Setenv("DATASCOPE_USERNAME", "existing_user")
		os.Unsetenv("DATASCOPE_PASSWORD")
		os.Unsetenv("EXTRA_VAR")

		app := newApp()
		// Running a subcommand to trigger Before hook
		_ = app.Run(context.Background(), []string{"datascope-cli", "--env-file", envPath, "search"})

		// DATASCOPE_USERNAME was already set, so it should not be overloaded
		if got := os.Getenv("DATASCOPE_USERNAME"); got != "existing_user" {
			t.Errorf("expected DATASCOPE_USERNAME to remain 'existing_user', got %q", got)
		}

		// DATASCOPE_PASSWORD was empty, so it should be loaded from the file
		if got := os.Getenv("DATASCOPE_PASSWORD"); got != "file_pass" {
			t.Errorf("expected DATASCOPE_PASSWORD to be 'file_pass', got %q", got)
		}

		// EXTRA_VAR was empty/unset, so it should be loaded from the file
		if got := os.Getenv("EXTRA_VAR"); got != "from_file" {
			t.Errorf("expected EXTRA_VAR to be 'from_file', got %q", got)
		}
	})

	t.Run("returns error when env file does not exist", func(t *testing.T) {
		app := newApp()
		app.ExitErrHandler = func(ctx context.Context, cmd *cli.Command, err error) {}
		err := app.Run(context.Background(), []string{"datascope-cli", "--env-file", "nonexistent.env", "search"})
		if err == nil {
			t.Fatal("expected error for nonexistent env file, got nil")
		}

		exitErr, ok := err.(cli.ExitCoder)
		if !ok {
			t.Fatalf("expected cli.ExitCoder, got %T: %v", err, err)
		}
		if exitErr.ExitCode() != 2 {
			t.Errorf("expected exit code 2, got %d", exitErr.ExitCode())
		}
	})
}

func TestParseFields(t *testing.T) {
	defaultFields := []string{"FieldA", "FieldB"}
	fieldSet := map[string][]string{
		"DEFAULT": defaultFields,
		"ALL":     {"FieldA", "FieldB", "FieldC"},
	}

	res, err := parseFields("+FieldC, FieldD", fieldSet)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res) != 4 {
		t.Fatalf("expected 4 fields, got %d", len(res))
	}

	// Verify original DEFAULT slice was not modified
	if len(fieldSet["DEFAULT"]) != 2 {
		t.Errorf("expected DEFAULT slice length to remain 2, got %d", len(fieldSet["DEFAULT"]))
	}
	if fieldSet["DEFAULT"][0] != "FieldA" || fieldSet["DEFAULT"][1] != "FieldB" {
		t.Errorf("expected DEFAULT slice to be unchanged, got %v", fieldSet["DEFAULT"])
	}
}
