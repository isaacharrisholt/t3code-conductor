package gateway

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/isaacharrisholt/t3code-conductor/internal/catalogue"
)

// Settings that change how T3 Code's own server behaves: its providers, worktrees, background
// work and accounts. The gateway has none of that, so it refuses them rather than store a
// setting that would do nothing. Everything else in T3's settings patch is a preference the
// clients apply, which the gateway keeps and hands back.
var unsupportedSettings = []string{
	"providerInstances", "worktreesDirectory", "worktreeCleanup", "storageCleanup",
	"backgroundActivity", "backgroundActivityProfile", "automaticGitFetchInterval", "providerHealthRefreshInterval",
	"usageLimitSources", "usagePriceOverrides", "usageModelAliases",
	"textGenerators", "secretProviders", "sourceControlHosts",
	"projectAgentBrowserAccessOverrides", "projectAutoPullOverrides", "projectScriptOverrides",
	"providers", "defaultProjectScripts", "requireConnectDeviceApproval", "enablePreviewTunnel",
}

// Patch keys that are operations on the model preferences rather than settings.
var modelPreferenceOperations = []string{"setModelFavorites", "setModelsHidden", "setProviderModelOrder", "migrateModelPreferences"}

type unsupportedSettingError struct{ setting string }

func (e *unsupportedSettingError) Error() string {
	return fmt.Sprintf("%s is not a setting this Conductor gateway can use", e.setting)
}

type modelRef struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
}

type modelPreference struct {
	HiddenModels []string `json:"hiddenModels"`
	ModelOrder   []string `json:"modelOrder"`
}

// Clients can still have the old gateway instance ids in saved drafts and
// preferences. Leave unrelated instances alone.
func canonicalProvider(id string) string {
	for _, p := range catalogue.Providers {
		if id == "conductor-"+p.Name {
			return p.Driver
		}
	}
	return id
}

func (r modelRef) canonical() modelRef {
	if r.Provider == "conductor-claude" && r.Model != "" {
		r.Model = claudeSlug(r.Model)
	}
	r.Provider = canonicalProvider(r.Provider)
	return r
}

func canonicalModels(provider string, ids []string) []string {
	out := ids[:0]
	for _, id := range ids {
		ref := modelRef{provider, id}.canonical()
		if !slices.Contains(out, ref.Model) {
			out = append(out, ref.Model)
		}
	}
	return out
}

// Environment and project settings both store model selections. Preserve
// options and fields introduced by newer clients when migrating them.
func migrateModelSelections(settings map[string]any) {
	for key, value := range settings {
		if !strings.HasSuffix(key, "ModelSelection") {
			continue
		}
		sel, _ := value.(map[string]any)
		id, _ := sel["instanceId"].(string)
		slug, _ := sel["model"].(string)
		ref := modelRef{id, slug}.canonical()
		if ref.Provider == id {
			continue
		}
		sel["instanceId"] = ref.Provider
		if slug == ref.Model {
			continue
		}
		sel["model"] = ref.Model
		m := initialCatalogue.lookup(slug)
		if m == nil || m.contextWindow(slug) == "" {
			continue
		}
		window := m.contextWindow(slug)
		if options, ok := sel["options"].(map[string]any); ok {
			options["contextWindow"] = window
		} else {
			options, _ := sel["options"].([]any)
			sel["options"] = append(options, map[string]any{"id": "contextWindow", "value": window})
		}
	}
	instances, _ := settings["providerInstances"].(map[string]any)
	for id, override := range instances {
		if canonical := canonicalProvider(id); id != canonical {
			instances[canonical] = override
			delete(instances, id)
		}
	}
}

// applySettingsPatch applies a T3 settings patch, as T3's applyServerSettingsPatch does
// (packages/shared/src/serverSettings.ts at v0.1.12), to the settings the gateway keeps.
func applySettingsPatch(current map[string]any, patch map[string]any) (map[string]any, error) {
	keys := make([]string, 0, len(patch))
	for k := range patch {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if slices.Contains(unsupportedSettings, k) {
			return nil, &unsupportedSettingError{k}
		}
	}

	var migrate struct {
		Favorites                []modelRef                 `json:"favorites"`
		ProviderModelPreferences map[string]modelPreference `json:"providerModelPreferences"`
	}
	if err := reshape(patch["migrateModelPreferences"], &migrate); err != nil {
		return nil, err
	}

	// Favourites: a whole list replaces; otherwise each change adds or removes one.
	var favorites []modelRef
	haveFavorites := false
	for _, source := range []any{patch["favorites"], current["favorites"]} {
		if source != nil {
			if err := reshape(source, &favorites); err != nil {
				return nil, err
			}
			haveFavorites = true
			break
		}
	}
	if !haveFavorites && migrate.Favorites != nil {
		favorites, haveFavorites = migrate.Favorites, true
	}
	original := favorites
	favorites = favorites[:0]
	for _, ref := range original {
		if ref = ref.canonical(); !slices.Contains(favorites, ref) {
			favorites = append(favorites, ref)
		}
	}
	var favoriteChanges []struct {
		modelRef
		Favorite bool `json:"favorite"`
	}
	if err := reshape(patch["setModelFavorites"], &favoriteChanges); err != nil {
		return nil, err
	}
	for _, change := range favoriteChanges {
		haveFavorites = true
		change.modelRef = change.canonical()
		i := slices.Index(favorites, change.modelRef)
		switch {
		case change.Favorite && i < 0:
			favorites = append(favorites, change.modelRef)
		case !change.Favorite && i >= 0:
			favorites = slices.Delete(favorites, i, i+1)
		}
	}

	// Hidden models and model order, per provider instance.
	var preferences map[string]modelPreference
	havePreferences := false
	for _, source := range []any{patch["providerModelPreferences"], current["providerModelPreferences"]} {
		if source != nil {
			if err := reshape(source, &preferences); err != nil {
				return nil, err
			}
			havePreferences = true
			break
		}
	}
	if !havePreferences && migrate.ProviderModelPreferences != nil {
		preferences, havePreferences = migrate.ProviderModelPreferences, true
	}
	// A client may have copied its local preferences here before the user
	// customised Conductor. Keep the gateway order first and merge both lists.
	for provider, p := range preferences {
		if id := canonicalProvider(provider); id != provider {
			other := preferences[id]
			p.HiddenModels = append(canonicalModels(provider, p.HiddenModels), other.HiddenModels...)
			p.ModelOrder = append(canonicalModels(provider, p.ModelOrder), other.ModelOrder...)
			preferences[id] = p
			delete(preferences, provider)
		}
	}
	for provider, p := range preferences {
		p.HiddenModels = canonicalModels(provider, p.HiddenModels)
		p.ModelOrder = canonicalModels(provider, p.ModelOrder)
		preferences[provider] = normalisePreference(p)
	}
	var hiddenChanges []struct {
		modelRef
		Hidden bool `json:"hidden"`
	}
	if err := reshape(patch["setModelsHidden"], &hiddenChanges); err != nil {
		return nil, err
	}
	var orderChange *struct {
		Provider   string   `json:"provider"`
		ModelOrder []string `json:"modelOrder"`
	}
	if err := reshape(patch["setProviderModelOrder"], &orderChange); err != nil {
		return nil, err
	}
	if len(hiddenChanges) > 0 || orderChange != nil {
		if preferences == nil {
			preferences = map[string]modelPreference{}
		}
		havePreferences = true
	}
	for _, change := range hiddenChanges {
		change.modelRef = change.canonical()
		p := preferences[change.Provider]
		p.HiddenModels = slices.DeleteFunc(slices.Clone(p.HiddenModels), func(m string) bool { return m == change.Model })
		if change.Hidden {
			p.HiddenModels = append(p.HiddenModels, change.Model)
		}
		preferences[change.Provider] = normalisePreference(p)
	}
	if orderChange != nil {
		id := canonicalProvider(orderChange.Provider)
		p := preferences[id]
		p.ModelOrder = canonicalModels(orderChange.Provider, orderChange.ModelOrder)
		preferences[id] = normalisePreference(p)
	}

	next := cloneJSON(current)
	for k, v := range patch {
		if slices.Contains(modelPreferenceOperations, k) || k == "favorites" || k == "providerModelPreferences" || k == "projectSettingsOverrides" {
			continue
		}
		// T3 sends a complete model selection, even when re-picking a shared
		// default without options. Only text generation accepts partial updates.
		if strings.HasSuffix(k, "ModelSelection") && k != "textGenerationModelSelection" {
			next[k] = v
		} else {
			next[k] = deepMerge(next[k], v)
		}
	}
	if haveFavorites {
		if favorites == nil {
			favorites = []modelRef{}
		}
		next["favorites"] = toJSONValue(favorites)
	}
	if havePreferences {
		next["providerModelPreferences"] = toJSONValue(preferences)
	}
	if overrides, ok := patch["projectSettingsOverrides"].(map[string]any); ok {
		next["projectSettingsOverrides"] = mergeProjectOverrides(next["projectSettingsOverrides"], overrides)
	}
	migrateModelSelections(next)
	projects, _ := next["projectSettingsOverrides"].(map[string]any)
	for _, entry := range projects {
		fields, _ := entry.(map[string]any)
		migrateModelSelections(fields)
	}
	return next, nil
}

func normalisePreference(p modelPreference) modelPreference {
	if p.HiddenModels == nil {
		p.HiddenModels = []string{}
	}
	if p.ModelOrder == nil {
		p.ModelOrder = []string{}
	}
	return p
}

// mergeProjectOverrides replaces or removes whole projects: within one, the patch's fields win,
// and null removes the project.
func mergeProjectOverrides(current any, patch map[string]any) map[string]any {
	next := map[string]any{}
	if existing, ok := current.(map[string]any); ok {
		for k, v := range existing {
			next[k] = v
		}
	}
	for project, entry := range patch {
		fields, ok := entry.(map[string]any)
		if !ok {
			delete(next, project)
			continue
		}
		merged := map[string]any{}
		if old, ok := next[project].(map[string]any); ok {
			for k, v := range old {
				merged[k] = v
			}
		}
		for k, v := range fields {
			merged[k] = v
		}
		if len(merged) == 0 {
			delete(next, project)
		} else {
			next[project] = merged
		}
	}
	return next
}

// deepMerge merges objects key by key; anything else in the patch replaces what was there.
func deepMerge(current, patch any) any {
	c, okC := current.(map[string]any)
	p, okP := patch.(map[string]any)
	if !okC || !okP {
		return patch
	}
	for k, v := range p {
		c[k] = deepMerge(c[k], v)
	}
	return c
}

// reshape decodes a JSON-shaped value into a typed one. A nil value leaves the target alone.
func reshape(value any, into any) error {
	if value == nil {
		return nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, into)
}

func toJSONValue(v any) any {
	var out any
	_ = reshape(v, &out)
	return out
}

// cloneJSON deep-copies a JSON object, giving an empty one for nil.
func cloneJSON(m map[string]any) map[string]any {
	out := map[string]any{}
	if m != nil {
		_ = reshape(m, &out)
	}
	return out
}
