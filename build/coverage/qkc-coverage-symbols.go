//go:build ignore

// Read a JSON list of Go source files and locate their named functions and methods.
package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"log"
	"os"
)

// Start and End use Go's one-based line and byte column. End is exclusive.
type function struct {
	Name  string `json:"name"`
	Start [2]int `json:"start"`
	End   [2]int `json:"end"`
}

func main() {
	var files []string
	if err := json.NewDecoder(os.Stdin).Decode(&files); err != nil {
		log.Fatal(err)
	}
	result := make(map[string][]function, len(files))
	for _, path := range files {
		positions := token.NewFileSet()
		file, err := parser.ParseFile(positions, path, nil, parser.SkipObjectResolution)
		if err != nil {
			log.Fatal(err)
		}
		result[path] = []function{}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil {
				// Methods on different receiver types can share a name in the same file.
				name = "(" + types.ExprString(fn.Recv.List[0].Type) + ")." + name
			}
			start, end := positions.Position(fn.Pos()), positions.Position(fn.End())
			result[path] = append(result[path], function{name, [2]int{start.Line, start.Column}, [2]int{end.Line, end.Column}})
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		log.Fatal(err)
	}
}
