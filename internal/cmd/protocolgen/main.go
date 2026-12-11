// Command protocolgen writes the protocol minors the SDK asks CheckCompatibility for.
//
// protocol.json names each package the client calls. protocolgen reads the vendored version
// table (proto/public/protocol/v1/table.proto) from stdin, as `buf build
// --as-file-descriptor-set` writes it, gives each package the minor the table has, and
// rewrites protocol.json and minors.go, the same map as Go. `make protos` runs it after every
// generate, and CI fails when the committed files drift from the vendored protos.
//
// The table is a repeated FileOptions extension, which gen/ leaves out (see buf.gen.yaml), so
// each entry is read from the options' unknown fields.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
)

const (
	tablePath = "public/protocol/v1/table.proto"
	// tableField is the number of public.protocol.v1.packages, the FileOptions extension that
	// holds the table's entries.
	tableField = 52001
	jsonFile   = "protocol.json"
	goFile     = "minors.go"
)

func main() {
	if err := run(os.Stdin, "."); err != nil {
		fmt.Fprintln(os.Stderr, "protocolgen:", err)
		os.Exit(1)
	}
}

// manifest is protocol.json, in the format every pug SDK writes.
type manifest struct {
	Format   int              `json:"format"`
	Requires map[string]int32 `json:"requires"`
	Optional map[string]int32 `json:"optional"`
}

// run fills in dir's protocol.json from the table image and writes minors.go beside it. It
// writes nothing unless every package checks out.
func run(table io.Reader, dir string) error {
	entries, err := readTable(table)
	if err != nil {
		return err
	}
	m, err := readManifest(dir)
	if err != nil {
		return err
	}
	for pkg := range m.Requires {
		e, ok := entries[pkg]
		switch {
		case !ok:
			return fmt.Errorf("%s: %s requires it, and the version table doesn't list it", pkg, jsonFile)
		case e.GetStatus() != protocolv1.PackageStatus_PACKAGE_STATUS_SERVED &&
			e.GetStatus() != protocolv1.PackageStatus_PACKAGE_STATUS_DEPRECATED:
			return fmt.Errorf("%s: the version table marks it %s", pkg, e.GetStatus())
		case e.GetMinor() < 1:
			return fmt.Errorf("%s: the version table gives minor %d, and minors start at 1", pkg, e.GetMinor())
		}
		m.Requires[pkg] = e.GetMinor()
	}
	m.Optional = map[string]int32{}

	out, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	src, err := minorsSource(m.Requires)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, jsonFile), append(out, '\n'), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, goFile), src, 0o600)
}

func readTable(r io.Reader) (map[string]*protocolv1.TableEntry, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	// An empty resolver keeps every extension unknown, whatever this binary registers.
	set := &descriptorpb.FileDescriptorSet{}
	if err := (proto.UnmarshalOptions{Resolver: new(protoregistry.Types)}).Unmarshal(b, set); err != nil {
		return nil, fmt.Errorf("reading the table image: %w", err)
	}
	for _, f := range set.GetFile() {
		if f.GetName() == tablePath {
			return tableEntries(f.GetOptions().ProtoReflect().GetUnknown())
		}
	}
	return nil, fmt.Errorf("the image on stdin has no %s", tablePath)
}

func tableEntries(raw []byte) (map[string]*protocolv1.TableEntry, error) {
	entries := map[string]*protocolv1.TableEntry{}
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, fmt.Errorf("decoding %s's options: %w", tablePath, protowire.ParseError(n))
		}
		raw = raw[n:]
		if num != tableField || typ != protowire.BytesType {
			if n = protowire.ConsumeFieldValue(num, typ, raw); n < 0 {
				return nil, fmt.Errorf("decoding %s's options: %w", tablePath, protowire.ParseError(n))
			}
			raw = raw[n:]
			continue
		}
		v, n := protowire.ConsumeBytes(raw)
		if n < 0 {
			return nil, fmt.Errorf("decoding %s's options: %w", tablePath, protowire.ParseError(n))
		}
		raw = raw[n:]
		e := &protocolv1.TableEntry{}
		if err := proto.Unmarshal(v, e); err != nil {
			return nil, fmt.Errorf("decoding a version table entry: %w", err)
		}
		if _, dup := entries[e.GetName()]; dup {
			return nil, fmt.Errorf("%s: the version table lists it twice", e.GetName())
		}
		entries[e.GetName()] = e
	}
	return entries, nil
}

func readManifest(dir string) (manifest, error) {
	var m manifest
	b, err := fs.ReadFile(os.DirFS(dir), jsonFile)
	if err != nil {
		return m, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return m, fmt.Errorf("%s: %w", jsonFile, err)
	}
	switch {
	case m.Format != 1:
		return m, fmt.Errorf("%s: format %d, and protocolgen writes format 1", jsonFile, m.Format)
	case len(m.Requires) == 0:
		return m, errors.New(jsonFile + ": requires names no package")
	case len(m.Optional) > 0:
		return m, errors.New(jsonFile + ": optional must be empty, since the SDK has no opt-in feature")
	}
	return m, nil
}

func minorsSource(minors map[string]int32) ([]byte, error) {
	var b bytes.Buffer
	b.WriteString(`// Code generated by internal/cmd/protocolgen. DO NOT EDIT.

package pug

// requiredMinors is each package the client calls, at the minor its vendored protos have, as
// protocol.json lists them.
var requiredMinors = map[string]int32{
`)
	for _, pkg := range slices.Sorted(maps.Keys(minors)) {
		fmt.Fprintf(&b, "\t%q: %d,\n", pkg, minors[pkg])
	}
	b.WriteString("}\n")
	return format.Source(b.Bytes())
}
