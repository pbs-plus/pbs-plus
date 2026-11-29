package tape

import (
	"regexp"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/web/js"
)

var textfieldXType = regexp.MustCompile(`xtype:\s*'textfield'`)

func objectLiteral(src string, start int) string {
	depth := 0
	for i := start; i < len(src); i++ {
		switch src[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return src[start : i+1]
			}
		}
	}
	return src[start:]
}

func TestToolbarTextfieldsAreNeverSubmitted(t *testing.T) {
	for _, value := range Definitions() {
		src := string(js.Render(value))
		for _, match := range textfieldXType.FindAllStringIndex(src, -1) {
			open := strings.LastIndex(src[:match[0]], "{")
			literal := objectLiteral(src, open)
			if !strings.Contains(literal, "submitValue: false") {
				t.Fatalf("textfield at offset %d has no submitValue: false:\n%s", match[0], literal)
			}
		}
	}
}
