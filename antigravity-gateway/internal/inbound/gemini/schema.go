package gemini

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	maxSchemaDepth       = 64
	maxDescriptionLength = 8192
)

// CleanJSONSchema 参考 Antigravity-Manager 的 json_schema.rs，清洗工具参数与 responseSchema
// 以满足 Gemini v1internal 要求：
//  1. 递归收集所有层级的 $defs/definitions 并安全展开 $ref（带循环引用检测防 OOM）；
//  2. 移除 Gemini 不支持的 JSON Schema 校验/元字段；
//  3. 展平 ["string", "null"] 联合类型与可空 anyOf/oneOf；
//  4. 将 const 转为单元素 enum，type 规范为小写；
//  5. 对超长 description 做安全截断。
func CleanJSONSchema(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil
	}
	return cleanSchemaValue(v)
}

func cleanSchemaValue(v any) any {
	defs := map[string]any{}
	collectAllDefs(v, defs)

	if m, ok := v.(map[string]any); ok {
		delete(m, "$defs")
		delete(m, "definitions")
		active := map[string]struct{}{}
		flattenRefs(m, defs, 0, active)
	}
	cleanRecursive(v, 0)
	return v
}

func collectAllDefs(v any, defs map[string]any) {
	switch node := v.(type) {
	case map[string]any:
		for _, defKey := range []string{"$defs", "definitions"} {
			if d, ok := node[defKey].(map[string]any); ok {
				for k, val := range d {
					if _, exists := defs[k]; !exists {
						defs[k] = deepCopy(val)
					}
				}
			}
		}
		for k, val := range node {
			if k != "$defs" && k != "definitions" {
				collectAllDefs(val, defs)
			}
		}
	case []any:
		for _, item := range node {
			collectAllDefs(item, defs)
		}
	}
}

func flattenRefs(m map[string]any, defs map[string]any, depth int, active map[string]struct{}) {
	if refVal, hasRef := m["$ref"]; hasRef {
		refPath, _ := refVal.(string)
		delete(m, "$ref")
		if depth >= maxSchemaDepth {
			m["type"] = "string"
			appendHint(m, fmt.Sprintf("(Unresolved $ref: %s)", refPath))
			return
		}
		parts := strings.Split(refPath, "/")
		refName := parts[len(parts)-1]
		if _, cyclic := active[refName]; cyclic {
			m["type"] = "object"
			appendHint(m, fmt.Sprintf("(Cyclic $ref: %s)", refPath))
			return
		}
		if defSchema, ok := defs[refName].(map[string]any); ok {
			copied, _ := deepCopy(defSchema).(map[string]any)
			for k, val := range copied {
				if _, exists := m[k]; !exists {
					m[k] = val
				}
			}
			active[refName] = struct{}{}
			if _, stillRef := m["$ref"]; stillRef {
				flattenRefs(m, defs, depth+1, active)
			} else {
				flattenChildren(m, defs, depth+1, active)
			}
			delete(active, refName)
			return
		}
		m["type"] = "string"
		appendHint(m, fmt.Sprintf("(Unresolved $ref: %s)", refPath))
		return
	}
	if depth < maxSchemaDepth {
		flattenChildren(m, defs, depth+1, active)
	}
}

func flattenChildren(m map[string]any, defs map[string]any, depth int, active map[string]struct{}) {
	for _, v := range m {
		switch child := v.(type) {
		case map[string]any:
			flattenRefs(child, defs, depth, active)
		case []any:
			for _, item := range child {
				if itemMap, ok := item.(map[string]any); ok {
					flattenRefs(itemMap, defs, depth, active)
				}
			}
		}
	}
}

var unsupportedSchemaKeys = []string{
	"$schema",
	"$id",
	"$comment",
	"$defs",
	"definitions",
	"additionalProperties",
	"propertyNames",
	"default",
	"examples",
	"uniqueItems",
	"exclusiveMinimum",
	"exclusiveMaximum",
	"multipleOf",
	"minLength",
	"maxLength",
	"pattern",
	"format",
	"minProperties",
	"maxProperties",
	"minItems",
	"maxItems",
	"contentEncoding",
	"contentMediaType",
	"readOnly",
	"writeOnly",
	"deprecated",
}

func cleanRecursive(v any, depth int) {
	if depth > maxSchemaDepth {
		return
	}
	switch node := v.(type) {
	case map[string]any:
		// nullable anyOf / oneOf simplification（先展开，再做不支持字段清理）
		for _, unionKey := range []string{"anyOf", "oneOf"} {
			if arr, ok := node[unionKey].([]any); ok {
				if chosen := simplifyUnion(arr); chosen != nil {
					delete(node, unionKey)
					for k, val := range chosen {
						if _, exists := node[k]; !exists {
							node[k] = val
						}
					}
				}
			}
		}

		for _, k := range unsupportedSchemaKeys {
			delete(node, k)
		}

		// const -> single-value enum
		if c, ok := node["const"]; ok {
			delete(node, "const")
			if _, hasEnum := node["enum"]; !hasEnum {
				node["enum"] = []any{c}
			}
		}

		// description truncation
		if desc, ok := node["description"].(string); ok {
			node["description"] = sanitizeDescription(desc)
		}

		// union type: ["string", "null"] -> "string"
		if tArr, ok := node["type"].([]any); ok {
			chosen := "string"
			for _, item := range tArr {
				if s, ok := item.(string); ok && !strings.EqualFold(s, "null") {
					chosen = strings.ToLower(s)
					break
				}
			}
			node["type"] = chosen
		} else if tStr, ok := node["type"].(string); ok {
			node["type"] = strings.ToLower(tStr)
		}

		// recurse into properties / items / remaining children
		if props, ok := node["properties"].(map[string]any); ok {
			for _, pv := range props {
				cleanRecursive(pv, depth+1)
			}
			// ensure required only references existing properties
			if reqArr, ok := node["required"].([]any); ok {
				filtered := make([]any, 0, len(reqArr))
				for _, r := range reqArr {
					if rs, ok := r.(string); ok {
						if _, exists := props[rs]; exists {
							filtered = append(filtered, rs)
						}
					}
				}
				if len(filtered) == 0 {
					delete(node, "required")
				} else {
					node["required"] = filtered
				}
			}
		}
		if items, ok := node["items"]; ok {
			cleanRecursive(items, depth+1)
		}
		for k, val := range node {
			if k == "properties" || k == "items" {
				continue
			}
			cleanRecursive(val, depth+1)
		}

		// If object has properties but missing type, set type: "object"
		if _, hasProps := node["properties"]; hasProps {
			if _, hasType := node["type"]; !hasType {
				node["type"] = "object"
			}
		}
	case []any:
		for _, item := range node {
			cleanRecursive(item, depth+1)
		}
	}
}

func simplifyUnion(arr []any) map[string]any {
	var nonNull []map[string]any
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if t, _ := m["type"].(string); strings.EqualFold(t, "null") {
			continue
		}
		nonNull = append(nonNull, m)
	}
	if len(nonNull) == 1 {
		return nonNull[0]
	}
	if len(nonNull) > 1 {
		// Pick the first concrete branch (Gemini v1internal does not reliably support complex anyOf)
		return nonNull[0]
	}
	return nil
}

func sanitizeDescription(s string) string {
	runes := []rune(s)
	if len(runes) <= maxDescriptionLength {
		return s
	}
	return string(runes[:maxDescriptionLength-15]) + "... [truncated]"
}

func appendHint(m map[string]any, hint string) {
	desc, _ := m["description"].(string)
	if strings.Contains(desc, hint) {
		return
	}
	if desc != "" {
		desc += " "
	}
	m["description"] = desc + hint
}

func deepCopy(v any) any {
	switch node := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(node))
		for k, val := range node {
			out[k] = deepCopy(val)
		}
		return out
	case []any:
		out := make([]any, len(node))
		for i, val := range node {
			out[i] = deepCopy(val)
		}
		return out
	default:
		return v
	}
}
