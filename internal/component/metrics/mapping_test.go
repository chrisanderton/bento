package metrics

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/bloblang"
	"github.com/warpstreamlabs/bento/internal/bloblang/query"
	"github.com/warpstreamlabs/bento/internal/log"
)

func TestPathMapping(t *testing.T) {
	type testCase struct {
		input    string
		inLabels []string
		inValues []string
		output   string
		labels   []string
		values   []string
	}
	type test struct {
		name    string
		mapping string
		cases   []testCase
	}
	tests := []test{
		{
			name:    "delete some",
			mapping: `if this.contains("foo") { deleted() }`,
			cases: []testCase{
				{
					input:  "foo",
					output: "",
				},
				{
					input:  "foo",
					output: "",
				},
				{
					input:  "hello foo world",
					output: "",
				},
				{
					input:  "hello world",
					output: "hello world",
				},
				{
					input:    "hello world",
					inLabels: []string{"foo", "bar"},
					inValues: []string{"foo1", "bar1"},
					output:   "hello world",
					labels:   []string{"bar", "foo"},
					values:   []string{"bar1", "foo1"},
				},
			},
		},
		{
			name:    "throw an error",
			mapping: `root = throw("nope")`,
			cases:   []testCase{{input: "foo", output: "foo"}},
		},
		{
			name: "set a static label",
			mapping: `root = this
			 meta foo = "bar"`,
			cases: []testCase{
				{
					input: "foo", output: "foo",
					labels: []string{"foo"},
					values: []string{"bar"},
				},
				{
					input: "foo", output: "foo",
					inLabels: []string{"a", "b"},
					inValues: []string{"a1", "b1"},
					labels:   []string{"a", "b", "foo"},
					values:   []string{"a1", "b1", "bar"},
				},
			},
		},
		{
			name: "set two static labels",
			mapping: `root = this
			 meta foo = "bar"
			 meta bar = "baz"`,
			cases: []testCase{
				{
					input: "foo", output: "foo",
					labels: []string{"bar", "foo"},
					values: []string{"baz", "bar"},
				},
			},
		},
		{
			name:    "replace foo with bar",
			mapping: `this.replace_all("foo","bar")`,
			cases: []testCase{
				{input: "foo", output: "bar"},
				{input: "hello foo world", output: "hello bar world"},
				{input: "hello world", output: "hello world"},
			},
		},
		{
			name:    "empty mapping",
			mapping: ``,
			cases: []testCase{
				{input: "foo", output: "foo"},
				{input: "hello world", output: "hello world"},
			},
		},
		{
			name:    "wrong value mapping",
			mapping: `root = 10`,
			cases: []testCase{
				{input: "foo", output: "foo"},
				{input: "hello world", output: "hello world"},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m, err := NewMapping(test.mapping, log.Noop())
			require.NoError(t, err)
			for i, def := range test.cases {
				out, labels, values := m.mapPath(def.input, def.inLabels, def.inValues)
				assert.Equal(t, def.output, out, strconv.Itoa(i))
				assert.Equal(t, def.labels, labels, strconv.Itoa(i))
				assert.Equal(t, def.values, values, strconv.Itoa(i))
			}
		})
	}
}

func TestStaticVars(t *testing.T) {
	mOne, err := NewMapping(`
meta from_a = $a | "nope"
meta from_b = $b | "nope"
meta from_c = $c | "nope"
`, log.Noop())
	require.NoError(t, err)

	mTwo := mOne.WithStaticVars(map[string]any{
		"a": "a value",
		"b": "b value",
	})

	mThree := mTwo.WithStaticVars(map[string]any{
		"c": "c value",
	})

	out, labels, values := mOne.mapPath("hello world", nil, nil)
	assert.Equal(t, "hello world", out)
	assert.Equal(t, []string{"from_a", "from_b", "from_c"}, labels)
	assert.Equal(t, []string{"nope", "nope", "nope"}, values)

	out, labels, values = mTwo.mapPath("hello world", nil, nil)
	assert.Equal(t, "hello world", out)
	assert.Equal(t, []string{"from_a", "from_b", "from_c"}, labels)
	assert.Equal(t, []string{"a value", "b value", "nope"}, values)

	out, labels, values = mThree.mapPath("hello world", nil, nil)
	assert.Equal(t, "hello world", out)
	assert.Equal(t, []string{"from_a", "from_b", "from_c"}, labels)
	assert.Equal(t, []string{"a value", "b value", "c value"}, values)
}

func TestNewMappingWithEnvironment(t *testing.T) {
	pureEnv := bloblang.GlobalEnvironment().OnlyPure().WithDisabledImports()
	require.NoError(t, pureEnv.RegisterFunction(
		query.NewFunctionSpec(query.FunctionCategoryGeneral, "custom_metric_prefix", ""),
		func(_ *query.ParsedParams) (query.Function, error) {
			return query.ClosureFunction("custom_metric_prefix", func(_ query.FunctionContext) (any, error) {
				return "svc_", nil
			}, nil), nil
		},
	))

	_, err := NewMappingWithEnvironment(`root = env("HOME")`, log.Noop(), pureEnv)
	require.Error(t, err)
	assert.ErrorContains(t, err, "unrecognised function")

	_, err = NewMappingWithEnvironment("import \"example.blobl\"\nroot = this", log.Noop(), pureEnv)
	require.Error(t, err)
	assert.ErrorContains(t, err, "imports are disabled")

	m, err := NewMappingWithEnvironment(`root = custom_metric_prefix() + this.replace_all("foo", "bar")`, log.Noop(), pureEnv)
	require.NoError(t, err)
	out, _, _ := m.mapPath("foo_total", nil, nil)
	assert.Equal(t, "svc_bar_total", out)
}
