package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/enterpilot/gomodel/internal/encryption"
	"github.com/enterpilot/gomodel/internal/storage"
	"github.com/enterpilot/gomodel/internal/storage/sqlx"
)

const (
	oldName = "edenai"
	newName = "edenai-eu"
	euBase  = "https://api.eu.edenai.run/v3"
)

func main() {
	dbPath := flag.String("db", "/opt/gomodel/data/gomodel.db", "SQLite database path")
	envPath := flag.String("env", "/opt/gomodel/.env", "env file with GOMODEL_ENCRYPTION_KEY")
	modelsJSON := flag.String("models", `["claude-sonnet-5.5","claude-opus-5","gemini-2.5-pro","mistral-large-3"]`, "allowlist JSON array")
	flag.Parse()

	if err := run(*dbPath, *envPath, *modelsJSON); err != nil {
		fmt.Fprintf(os.Stderr, "resealedenai: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("resealedenai: inserted %s with allowlist %s\n", newName, *modelsJSON)
}

func run(dbPath, envPath, modelsJSON string) error {
	ctx := context.Background()

	var allowlist []string
	if err := json.Unmarshal([]byte(modelsJSON), &allowlist); err != nil {
		return fmt.Errorf("invalid --models JSON: %w", err)
	}
	if len(allowlist) == 0 {
		return fmt.Errorf("--models must not be empty")
	}
	allowlistJSON, err := json.Marshal(allowlist)
	if err != nil {
		return err
	}

	st, err := storage.NewSQLite(storage.SQLiteConfig{Path: dbPath})
	if err != nil {
		return err
	}
	defer st.Close()
	raw := st.DB()

	sqlxdb, err := sqlx.NewSQLite(raw)
	if err != nil {
		return err
	}
	keyStore, err := encryption.NewSQLKeyStore(ctx, sqlxdb)
	if err != nil {
		return err
	}
	key, err := readEnvValue(envPath, "GOMODEL_ENCRYPTION_KEY")
	if err != nil {
		return err
	}
	box, err := encryption.Open(ctx, keyStore, encryption.Options{Key: key})
	if err != nil {
		return err
	}

	var exists int
	if err := raw.QueryRowContext(ctx, `SELECT COUNT(*) FROM provider_credentials WHERE name = ?`, newName).Scan(&exists); err != nil {
		return err
	}
	if exists != 0 {
		return fmt.Errorf("%s already exists", newName)
	}

	var oldKeysJSON string
	if err := raw.QueryRowContext(ctx, `SELECT api_keys FROM provider_credentials WHERE name = ?`, oldName).Scan(&oldKeysJSON); err != nil {
		return fmt.Errorf("read %s: %w", oldName, err)
	}
	var oldKeys []string
	if err := json.Unmarshal([]byte(oldKeysJSON), &oldKeys); err != nil {
		return fmt.Errorf("parse %s api_keys: %w", oldName, err)
	}
	if len(oldKeys) == 0 {
		return fmt.Errorf("%s has no api_keys", oldName)
	}

	newKeys := make([]string, len(oldKeys))
	for i, sealed := range oldKeys {
		plain, err := box.Open(encryption.AAD("provider_credential", oldName, "api_keys"), sealed)
		if err != nil {
			return fmt.Errorf("open key %d: %w", i, err)
		}
		resealed, err := box.Seal(encryption.AAD("provider_credential", newName, "api_keys"), plain)
		if err != nil {
			return fmt.Errorf("seal key %d: %w", i, err)
		}
		newKeys[i] = resealed
	}
	newKeysJSON, err := json.Marshal(newKeys)
	if err != nil {
		return err
	}

	tx, err := raw.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
INSERT INTO provider_credentials
(name, type, api_keys, session_sticky_keys, billable, base_url, api_version, backend, auth_type, api_mode,
 vertex_project, vertex_location, service_account_file, service_account_json, service_account_json_base64,
 gcp_scope, proxy_url, models, models_mode, enabled, created_at, updated_at, api_key_proxy_urls)
SELECT ?, 'openai', ?, session_sticky_keys, billable, ?, api_version, backend, auth_type, api_mode,
 vertex_project, vertex_location, service_account_file, service_account_json, service_account_json_base64,
 gcp_scope, proxy_url, ?, 'allowlist', 1, strftime('%s','now'), strftime('%s','now'), api_key_proxy_urls
FROM provider_credentials WHERE name = ?`,
		newName, string(newKeysJSON), euBase, string(allowlistJSON), oldName)
	if err != nil {
		return fmt.Errorf("insert %s: %w", newName, err)
	}

	var checkKeysJSON, checkType, checkBase, checkModels, checkMode string
	if err := tx.QueryRowContext(ctx, `SELECT api_keys, type, base_url, models, models_mode FROM provider_credentials WHERE name = ?`, newName).Scan(&checkKeysJSON, &checkType, &checkBase, &checkModels, &checkMode); err != nil {
		return err
	}
	if checkType != "openai" || checkBase != euBase || checkMode != "allowlist" {
		return fmt.Errorf("unexpected new provider metadata: type=%q base=%q mode=%q", checkType, checkBase, checkMode)
	}
	var checkKeys []string
	if err := json.Unmarshal([]byte(checkKeysJSON), &checkKeys); err != nil {
		return err
	}
	for i, sealed := range checkKeys {
		if _, err := box.Open(encryption.AAD("provider_credential", newName, "api_keys"), sealed); err != nil {
			return fmt.Errorf("verify new key %d: %w", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return nil
}

func readEnvValue(path, key string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, key+"=") {
			return strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, key+"=")), `"'`), nil
		}
	}
	return "", fmt.Errorf("missing %s in %s", key, path)
}