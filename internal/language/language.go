package language

import (
	"fmt"
	"strings"
	"unicode"
)

const (
	Auto = "auto"
	ZH   = "zh"
	EN   = "en"
)

func Resolve(preference, task string) (string, error) {
	switch normalized := strings.ToLower(strings.TrimSpace(preference)); normalized {
	case "", Auto:
		if containsChinese(task) {
			return ZH, nil
		}
		return EN, nil
	case ZH, EN:
		return normalized, nil
	default:
		return "", fmt.Errorf("--lang must be one of auto, zh, en")
	}
}

func containsChinese(text string) bool {
	for _, r := range text {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}
