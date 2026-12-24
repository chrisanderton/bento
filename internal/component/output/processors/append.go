package processors

import (
	"errors"
	"strconv"

	"github.com/warpstreamlabs/bento/internal/bundle"
	"github.com/warpstreamlabs/bento/internal/component/output"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/pipeline"
)

// AppendFromConfig takes a variant arg of pipeline constructor functions and
// returns a new slice of them where the processors of the provided output
// configuration will also be initialized.
func AppendFromConfig(conf output.Config, mgr bundle.NewManagement, pipelines ...processor.PipelineConstructorFunc) []processor.PipelineConstructorFunc {
	if len(conf.Processors) > 0 {
		pipelines = append(pipelines, []processor.PipelineConstructorFunc{func() (processor.Pipeline, error) {
			processors := make([]processor.V1, len(conf.Processors))
			for j, procConf := range conf.Processors {
				var err error
				pMgr := mgr.IntoPath("processors", strconv.Itoa(j))
				processors[j], err = pMgr.NewProcessor(procConf)
				if err != nil {
					return nil, errors.Join(err, pipeline.CloseProcessors(processors[:j]))
				}
			}
			return pipeline.NewProcessor(processors...), nil
		}}...)
	}
	return pipelines
}

// WrapConstructor provides a way to define an output constructor without
// manually initializing processors of the config.
func WrapConstructor(fn func(output.Config, bundle.NewManagement) (output.Streamed, error)) bundle.OutputConstructor {
	return func(c output.Config, nm bundle.NewManagement, pcf ...processor.PipelineConstructorFunc) (output.Streamed, error) {
		pcf = AppendFromConfig(c, nm, pcf...)
		return output.NewWithPipelines(func() (output.Streamed, error) {
			return fn(c, nm)
		}, pcf...)
	}
}
